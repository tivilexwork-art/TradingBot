from __future__ import annotations

import json
import logging
import time
from threading import Event
from typing import Dict, List, Optional

import pandas as pd
import requests
import websocket

from .base_provider import MarketProvider, ProviderEventCallback, ProviderStatusCallback, StreamKlineEvent


BASE_URL = "https://api.binance.com/api/v3"
WS_BASE = "wss://stream.binance.com:9443/ws"


class BinanceProvider(MarketProvider):
    name = "binance"

    def __init__(self, timeout: int = 20) -> None:
        self.timeout = timeout
        self.session = requests.Session()

    def _normalize_interval(self, interval: str) -> str:
        value = str(interval).strip().lower()
        if value.endswith("m"):
            return value
        return f"{value}m"

    def _get(self, path: str, params: Optional[Dict[str, str]] = None) -> Dict:
        response = self.session.get(f"{BASE_URL}{path}", params=params or {}, timeout=self.timeout)
        response.raise_for_status()
        return response.json()

    def get_symbols(self) -> List[str]:
        data = self._get("/exchangeInfo")
        return [s["symbol"] for s in data.get("symbols", []) if s.get("status") == "TRADING"]

    def get_server_time_ms(self) -> int:
        data = self._get("/time")
        return int(data.get("serverTime", int(time.time() * 1000)))

    def get_historical_klines(self, symbol: str, interval: str, limit: int = 500) -> pd.DataFrame:
        api_interval = self._normalize_interval(interval)
        params = {"symbol": symbol, "interval": api_interval, "limit": str(limit)}
        data = self._get("/klines", params=params)
        if not data:
            raise ValueError("No se recibieron velas para ese activo/intervalo")

        rows = []
        for row in data:
            rows.append(
                {
                    "timestamp": pd.to_datetime(int(row[0]), unit="ms", utc=True),
                    "open": float(row[1]),
                    "high": float(row[2]),
                    "low": float(row[3]),
                    "close": float(row[4]),
                    "volume": float(row[5]),
                }
            )
        return pd.DataFrame(rows).sort_values("timestamp").reset_index(drop=True)

    # Backward compatibility
    def get_klines(self, symbol: str, interval: str = "1m", limit: int = 500) -> pd.DataFrame:
        return self.get_historical_klines(symbol=symbol, interval=interval, limit=limit)

    def stream_klines(
        self,
        symbol: str,
        interval: str,
        on_event: ProviderEventCallback,
        stop_event: Event,
        on_status: Optional[ProviderStatusCallback] = None,
    ) -> None:
        api_interval = self._normalize_interval(interval)
        ws_url = f"{WS_BASE}/{symbol.lower()}@kline_{api_interval}"
        logger = logging.getLogger(__name__)
        reconnect_backoff_s = 1.0

        while not stop_event.is_set():
            ws = None
            try:
                ws = websocket.create_connection(ws_url, timeout=10)
                ws.settimeout(1)
                reconnect_backoff_s = 1.0
                last_message_ms = int(time.time() * 1000)
                last_ping_ms = 0
                if on_status:
                    on_status("connected")

                while not stop_event.is_set():
                    now_ms = int(time.time() * 1000)
                    if now_ms - last_message_ms > 15_000 and now_ms - last_ping_ms > 10_000:
                        try:
                            ws.ping("keepalive")
                            last_ping_ms = now_ms
                        except Exception:
                            raise RuntimeError("ping_failed")

                    if now_ms - last_message_ms > 45_000:
                        raise RuntimeError("heartbeat_timeout")

                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        continue

                    if not raw:
                        continue
                    last_message_ms = int(time.time() * 1000)
                    msg = json.loads(raw)
                    kline = msg.get("k")
                    if not kline:
                        continue

                    event = StreamKlineEvent(
                        provider=self.name,
                        symbol=symbol,
                        interval=interval,
                        open_time_ms=int(kline.get("t", 0)),
                        close_time_ms=int(kline.get("T", 0)),
                        open=float(kline.get("o", 0)),
                        high=float(kline.get("h", 0)),
                        low=float(kline.get("l", 0)),
                        close=float(kline.get("c", 0)),
                        volume=float(kline.get("v", 0)),
                        is_closed=bool(kline.get("x", False)),
                        exchange_time_ms=int(msg.get("E", 0)) or int(kline.get("t", 0)),
                    )
                    on_event(event)
            except Exception as exc:
                if on_status:
                    on_status(f"reconnecting ({exc})")
                logger.warning("Binance stream reconnect: %s", exc)
                stop_event.wait(reconnect_backoff_s)
                reconnect_backoff_s = min(reconnect_backoff_s * 2.0, 30.0)
            finally:
                if ws is not None:
                    try:
                        ws.close()
                    except Exception:
                        pass


_DEFAULT_BINANCE_PROVIDER = BinanceProvider()


def get_symbols() -> List[str]:
    return _DEFAULT_BINANCE_PROVIDER.get_symbols()


def get_klines(symbol: str, interval: str = "1m", limit: int = 500) -> pd.DataFrame:
    return _DEFAULT_BINANCE_PROVIDER.get_klines(symbol=symbol, interval=interval, limit=limit)
