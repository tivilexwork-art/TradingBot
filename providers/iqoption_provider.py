from __future__ import annotations

"""
Adaptador opcional para IQ Option usando una API NO OFICIAL.
No se activa por defecto porque depende de terceros y puede romperse si la
biblioteca comunitaria cambia.
"""

from dataclasses import dataclass
from difflib import get_close_matches
import logging
import time
from threading import Event
from typing import Dict, List, Optional

import pandas as pd

from .base_provider import MarketProvider, ProviderEventCallback, ProviderStatusCallback, StreamKlineEvent


@dataclass
class IQInstrument:
    symbol: str
    active_id: int | None = None


class IQOptionProvider(MarketProvider):
    name = "iqoption"

    def __init__(self, email: Optional[str], password: Optional[str], account_type: str = "PRACTICE") -> None:
        self.email = email
        self.password = password
        self.account_type = account_type
        self._api = None

    def connect(self) -> None:
        if self._api is not None:
            try:
                if bool(self._api.check_connect()):
                    return
            except Exception:
                pass
            self._api = None

        if not self.email or not self.password:
            raise ValueError("Faltan credenciales de IQ Option en config.toml ([iqoption].email/password).")

        try:
            from iqoptionapi.stable_api import IQ_Option
        except ImportError as exc:
            raise ImportError(
                "No se pudo importar iqoptionapi.stable_api "
                f"({exc}). Instala la version correcta y dependencias:\n"
                "python -m pip uninstall -y iqoptionapi\n"
                "python -m pip install websocket-client\n"
                "python -m pip install git+https://github.com/iqoptionapi/iqoptionapi.git"
            ) from exc

        api = IQ_Option(self.email, self.password)
        ok, reason = api.connect()
        if not ok:
            raise RuntimeError(f"No se pudo iniciar sesion en IQ Option: {reason}")

        try:
            api.change_balance(self.account_type)
        except Exception:
            pass

        self._api = api

    def _active_map(self) -> Dict[str, int]:
        last_exc: Exception | None = None
        for attempt in range(2):
            self.connect()
            try:
                self._api.update_ACTIVES_OPCODE()
                actives = self._api.get_all_ACTIVES_OPCODE() or {}
                if not isinstance(actives, dict):
                    return {}
                return {str(symbol): int(active_id) for symbol, active_id in actives.items() if isinstance(symbol, str)}
            except Exception as exc:
                last_exc = exc
                self._api = None
                if attempt == 0:
                    time.sleep(0.3)
                    continue
                break

        raise RuntimeError(f"No se pudo actualizar la lista de activos de IQ Option: {last_exc}") from last_exc

    def get_instruments(self) -> List[IQInstrument]:
        actives = self._active_map()
        return [IQInstrument(symbol=symbol, active_id=active_id) for symbol, active_id in sorted(actives.items())]

    def get_symbols(self) -> List[str]:
        return [item.symbol for item in self.get_instruments()]

    def _normalize_interval_seconds(self, interval: str | int) -> int:
        value = str(interval).strip().lower()
        if value.endswith("m"):
            return int(value[:-1]) * 60
        if value.isdigit():
            number = int(value)
            if number in {1, 3, 5, 15, 30}:
                return number * 60
            return number
        raise ValueError(f"Intervalo no soportado para IQ Option: {interval}")

    def get_historical_klines(self, symbol: str, interval: str = "1m", limit: int = 300) -> pd.DataFrame:
        interval_seconds = self._normalize_interval_seconds(interval)

        actives = self._active_map()
        if symbol not in actives:
            suggestions = get_close_matches(symbol, list(actives.keys()), n=5, cutoff=0.6)
            suggestion_text = f" Sugerencias: {', '.join(suggestions)}." if suggestions else ""
            raise ValueError(f"Activo '{symbol}' no disponible en IQ Option.{suggestion_text}")

        candles = None
        for attempt in range(2):
            try:
                self.connect()
                candles = self._api.get_candles(symbol, interval_seconds, limit, int(time.time()))
                if candles:
                    break
            except Exception:
                self._api = None
                if attempt == 0:
                    time.sleep(0.3)
                    continue
                raise

        if not candles:
            # Retry once after refreshing active metadata.
            self._active_map()
            candles = self._api.get_candles(symbol, interval_seconds, limit, int(time.time()))
        if not candles:
            raise ValueError("No se recibieron velas de IQ Option para ese activo/intervalo.")

        rows = []
        for row in candles:
            rows.append(
                {
                    "timestamp": pd.to_datetime(int(row["from"]), unit="s", utc=True),
                    "open": float(row["open"]),
                    "high": float(row["max"]),
                    "low": float(row["min"]),
                    "close": float(row["close"]),
                    "volume": float(row.get("volume", 0.0)),
                }
            )

        return pd.DataFrame(rows).sort_values("timestamp").reset_index(drop=True)

    # Backward compatibility
    def get_klines(self, symbol: str, interval: str = "1", limit: int = 300) -> pd.DataFrame:
        return self.get_historical_klines(symbol=symbol, interval=interval, limit=limit)

    def get_server_time_ms(self) -> int:
        # The community library does not expose a robust public server-time endpoint.
        # Keep this explicit and let TimeSync smooth the effective offset.
        return int(time.time() * 1000)

    def stream_klines(
        self,
        symbol: str,
        interval: str,
        on_event: ProviderEventCallback,
        stop_event: Event,
        on_status: Optional[ProviderStatusCallback] = None,
    ) -> None:
        interval_seconds = self._normalize_interval_seconds(interval)
        poll_sleep = 1.0
        reconnect_backoff_s = 1.0
        logger = logging.getLogger(__name__)

        if on_status:
            on_status("polling-fallback")

        while not stop_event.is_set():
            try:
                candles = self.get_historical_klines(symbol=symbol, interval=interval, limit=2)
                if candles.empty:
                    time.sleep(poll_sleep)
                    continue

                row = candles.iloc[-1]
                open_time_ms = int(pd.Timestamp(row["timestamp"]).timestamp() * 1000)
                close_time_ms = open_time_ms + (interval_seconds * 1000) - 1
                now_ms = int(time.time() * 1000)

                on_event(
                    StreamKlineEvent(
                        provider=self.name,
                        symbol=symbol,
                        interval=interval,
                        open_time_ms=open_time_ms,
                        close_time_ms=close_time_ms,
                        open=float(row["open"]),
                        high=float(row["high"]),
                        low=float(row["low"]),
                        close=float(row["close"]),
                        volume=float(row.get("volume", 0.0)),
                        is_closed=now_ms >= close_time_ms,
                        exchange_time_ms=now_ms,
                    )
                )
                reconnect_backoff_s = 1.0
            except Exception as exc:
                if on_status:
                    on_status(f"polling-error ({exc})")
                logger.warning("IQ Option polling reconnect: %s", exc)
                self._api = None
                stop_event.wait(reconnect_backoff_s)
                reconnect_backoff_s = min(reconnect_backoff_s * 2.0, 20.0)
                continue
            time.sleep(poll_sleep)
