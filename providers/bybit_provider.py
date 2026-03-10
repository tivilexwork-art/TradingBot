from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass
from threading import Event
from typing import Dict, List, Optional

import pandas as pd
import requests
import websocket

from .base_provider import MarketProvider, ProviderEventCallback, ProviderStatusCallback, StreamKlineEvent


BASE_URL = "https://api.bybit.com"
WS_URL_BY_CATEGORY = {
    "spot": "wss://stream.bybit.com/v5/public/spot",
    "linear": "wss://stream.bybit.com/v5/public/linear",
    "inverse": "wss://stream.bybit.com/v5/public/inverse",
}


@dataclass
class Instrument:
    symbol: str
    category: str
    status: str
    base_coin: str | None = None
    quote_coin: str | None = None


class BybitProvider(MarketProvider):
    name = "bybit"

    def __init__(
        self,
        timeout: int = 20,
        api_key: Optional[str] = None,
        api_secret: Optional[str] = None,
        category: str = "spot",
    ) -> None:
        self.timeout = timeout
        self.session = requests.Session()
        self.api_key = api_key
        self.api_secret = api_secret
        self.category = category

    def _normalize_interval(self, interval: str) -> str:
        value = str(interval).strip().lower()
        if value.endswith("m"):
            return value[:-1]
        return value

    def _get(self, path: str, params: Dict[str, str]) -> Dict:
        response = self.session.get(f"{BASE_URL}{path}", params=params, timeout=self.timeout)
        response.raise_for_status()
        data = response.json()
        if data.get("retCode") != 0:
            raise RuntimeError(f"Bybit API error: {data.get('retMsg')}")
        return data

    def get_instruments(self, category: Optional[str] = None, limit: int = 500) -> List[Instrument]:
        cat = category or self.category
        data = self._get("/v5/market/instruments-info", {"category": cat, "limit": str(limit)})
        items = data.get("result", {}).get("list", [])
        instruments: List[Instrument] = []
        for item in items:
            instruments.append(
                Instrument(
                    symbol=item.get("symbol", ""),
                    category=cat,
                    status=item.get("status", ""),
                    base_coin=item.get("baseCoin"),
                    quote_coin=item.get("quoteCoin"),
                )
            )
        return sorted(instruments, key=lambda x: x.symbol)

    def get_symbols(self) -> List[str]:
        instruments = self.get_instruments()
        return [inst.symbol for inst in instruments if (inst.status or "").lower() in {"trading", ""}]

    def get_server_time_ms(self) -> int:
        data = self._get("/v5/market/time", {})
        result = data.get("result", {})
        if "timeNano" in result:
            return int(int(result["timeNano"]) / 1_000_000)
        if "timeSecond" in result:
            return int(result["timeSecond"]) * 1000
        return int(time.time() * 1000)

    def get_historical_klines(self, symbol: str, interval: str, limit: int = 300) -> pd.DataFrame:
        rest_interval = self._normalize_interval(interval)
        data = self._get(
            "/v5/market/kline",
            {
                "category": self.category,
                "symbol": symbol,
                "interval": rest_interval,
                "limit": str(limit),
            },
        )
        items = data.get("result", {}).get("list", [])
        if not items:
            raise ValueError("No se recibieron velas para ese activo/intervalo")
        rows = []
        for row in items:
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
    def get_klines(self, symbol: str, interval: str, limit: int = 300, category: str = "spot") -> pd.DataFrame:
        self.category = category
        return self.get_historical_klines(symbol=symbol, interval=interval, limit=limit)

    def stream_klines(
        self,
        symbol: str,
        interval: str,
        on_event: ProviderEventCallback,
        stop_event: Event,
        on_status: Optional[ProviderStatusCallback] = None,
    ) -> None:
        ws_interval = self._normalize_interval(interval)
        topic = f"kline.{ws_interval}.{symbol}"
        subscribe_payload = json.dumps({"op": "subscribe", "args": [topic]})
        logger = logging.getLogger(__name__)
        reconnect_backoff_s = 1.0
        ws_url = WS_URL_BY_CATEGORY.get(self.category, WS_URL_BY_CATEGORY["spot"])

        while not stop_event.is_set():
            ws = None
            try:
                ws = websocket.create_connection(ws_url, timeout=10)
                ws.settimeout(1)
                ws.send(subscribe_payload)
                reconnect_backoff_s = 1.0
                last_message_ms = int(time.time() * 1000)
                last_ping_ms = 0
                if on_status:
                    on_status("connected")

                while not stop_event.is_set():
                    now_ms = int(time.time() * 1000)
                    if now_ms - last_message_ms > 15_000 and now_ms - last_ping_ms > 10_000:
                        try:
                            ws.send(json.dumps({"op": "ping"}))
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
                    if msg.get("op") == "ping":
                        ws.send(json.dumps({"op": "pong"}))
                        continue
                    if msg.get("op") == "pong":
                        continue

                    if msg.get("topic") != topic:
                        continue

                    for entry in msg.get("data", []):
                        open_time_ms = int(entry.get("start", 0))
                        close_time_ms = int(entry.get("end", 0))
                        event = StreamKlineEvent(
                            provider=self.name,
                            symbol=symbol,
                            interval=interval,
                            open_time_ms=open_time_ms,
                            close_time_ms=close_time_ms,
                            open=float(entry.get("open", 0)),
                            high=float(entry.get("high", 0)),
                            low=float(entry.get("low", 0)),
                            close=float(entry.get("close", 0)),
                            volume=float(entry.get("volume", 0)),
                            is_closed=bool(entry.get("confirm", False)),
                            exchange_time_ms=int(entry.get("timestamp", 0)) or open_time_ms,
                        )
                        on_event(event)
            except Exception as exc:
                if on_status:
                    on_status(f"reconnecting ({exc})")
                logger.warning("Bybit stream reconnect: %s", exc)
                stop_event.wait(reconnect_backoff_s)
                reconnect_backoff_s = min(reconnect_backoff_s * 2.0, 30.0)
            finally:
                if ws is not None:
                    try:
                        ws.close()
                    except Exception:
                        pass
