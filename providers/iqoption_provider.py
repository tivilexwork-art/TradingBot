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
from typing import Any, Dict, List, Optional

import pandas as pd

from .base_provider import MarketProvider, ProviderEventCallback, ProviderStatusCallback, StreamKlineEvent


@dataclass
class IQInstrument:
    symbol: str
    active_id: int | None = None


class IQOptionProvider(MarketProvider):
    name = "iqoption"

    def __init__(
        self,
        email: Optional[str],
        password: Optional[str],
        account_type: str = "PRACTICE",
        prefer_realtime_stream: bool = True,
        poll_interval_sec: float = 0.6,
        active_cache_ttl_sec: int = 300,
    ) -> None:
        self.email = email
        self.password = password
        self.account_type = account_type
        self.prefer_realtime_stream = prefer_realtime_stream
        self.poll_interval_sec = max(0.3, float(poll_interval_sec))
        self.active_cache_ttl_sec = max(30, int(active_cache_ttl_sec))
        self._api = None
        self._active_map_cache: Dict[str, int] = {}
        self._active_map_cached_at_ms: int = 0
        self._server_offset_ms: float = 0.0
        self._server_offset_initialized: bool = False
        self._last_server_sync_local_ms: int = 0
        self._logger = logging.getLogger(__name__)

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

    def _active_map(self, force_refresh: bool = False) -> Dict[str, int]:
        now_ms = int(time.time() * 1000)
        if (
            not force_refresh
            and self._active_map_cache
            and (now_ms - self._active_map_cached_at_ms) < (self.active_cache_ttl_sec * 1000)
        ):
            return dict(self._active_map_cache)

        last_exc: Exception | None = None
        for attempt in range(2):
            self.connect()
            try:
                self._api.update_ACTIVES_OPCODE()
                actives = self._api.get_all_ACTIVES_OPCODE() or {}
                if not isinstance(actives, dict):
                    return {}
                parsed = {str(symbol): int(active_id) for symbol, active_id in actives.items() if isinstance(symbol, str)}
                self._active_map_cache = parsed
                self._active_map_cached_at_ms = int(time.time() * 1000)
                return dict(parsed)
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
        return list(self._active_map().keys())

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

    def _ensure_symbol_available(self, symbol: str) -> None:
        actives = self._active_map(force_refresh=False)
        if symbol in actives:
            return
        actives = self._active_map(force_refresh=True)
        if symbol in actives:
            return
        suggestions = get_close_matches(symbol, list(actives.keys()), n=5, cutoff=0.6)
        suggestion_text = f" Sugerencias: {', '.join(suggestions)}." if suggestions else ""
        raise ValueError(f"Activo '{symbol}' no disponible en IQ Option.{suggestion_text}")

    @staticmethod
    def _to_epoch_ms(value: Any) -> Optional[int]:
        if value is None:
            return None
        try:
            numeric = float(value)
        except Exception:
            return None
        if numeric <= 0:
            return None
        if numeric > 1e15:
            return int(numeric / 1_000_000)  # ns -> ms
        if numeric > 1e12:
            return int(numeric)  # already ms
        if numeric > 1e10:
            return int(numeric)  # maybe ms with fewer digits
        return int(numeric * 1000)  # sec -> ms

    def _fetch_candles(
        self,
        symbol: str,
        interval_seconds: int,
        limit: int,
        end_ts: Optional[int] = None,
        retries: int = 2,
    ) -> List[Dict[str, Any]]:
        if end_ts is None:
            end_ts = int(time.time())

        last_exc: Exception | None = None
        for attempt in range(max(1, retries)):
            try:
                self.connect()
                candles = self._api.get_candles(symbol, interval_seconds, limit, int(end_ts))
                if candles:
                    return list(candles)
            except Exception as exc:
                last_exc = exc
                self._api = None
                if attempt < retries - 1:
                    time.sleep(0.2)
                    continue
        if last_exc is not None:
            raise RuntimeError(f"No se pudieron obtener velas de IQ Option: {last_exc}") from last_exc
        return []

    def get_historical_klines(self, symbol: str, interval: str = "1m", limit: int = 300) -> pd.DataFrame:
        interval_seconds = self._normalize_interval_seconds(interval)
        self._ensure_symbol_available(symbol)
        end_ts = int(self.get_server_time_ms() / 1000)
        candles = self._fetch_candles(symbol=symbol, interval_seconds=interval_seconds, limit=limit, end_ts=end_ts, retries=2)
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

    def _read_server_time_ms_from_api(self) -> Optional[int]:
        if self._api is None:
            return None

        for attr_name in ("get_server_timestamp", "get_server_time"):
            fn = getattr(self._api, attr_name, None)
            if callable(fn):
                value = self._to_epoch_ms(fn())
                if value:
                    return value

        nested = getattr(self._api, "timesync", None)
        if nested is not None:
            for attr_name in ("server_timestamp", "server_time"):
                raw = getattr(nested, attr_name, None)
                value = self._to_epoch_ms(raw() if callable(raw) else raw)
                if value:
                    return value
        return None

    def get_server_time_ms(self) -> int:
        now_ms = int(time.time() * 1000)
        should_sync = (now_ms - self._last_server_sync_local_ms) > 3000 or not self._server_offset_initialized

        if should_sync:
            try:
                self.connect()
                server_ms = self._read_server_time_ms_from_api()
                if server_ms is not None:
                    sample_offset = float(server_ms - now_ms)
                    if not self._server_offset_initialized:
                        self._server_offset_ms = sample_offset
                        self._server_offset_initialized = True
                    else:
                        self._server_offset_ms = (self._server_offset_ms * 0.8) + (sample_offset * 0.2)
                    self._last_server_sync_local_ms = now_ms
            except Exception:
                pass

        if self._server_offset_initialized:
            return int(now_ms + self._server_offset_ms)
        return now_ms

    def _build_event_from_candle(
        self,
        symbol: str,
        interval: str,
        interval_seconds: int,
        candle: Dict[str, Any],
        exchange_time_ms: int,
    ) -> StreamKlineEvent:
        open_time_sec = int(candle.get("from") or candle.get("at") or (exchange_time_ms // 1000))
        open_time_ms = int(open_time_sec * 1000)
        close_time_ms = open_time_ms + (interval_seconds * 1000) - 1
        return StreamKlineEvent(
            provider=self.name,
            symbol=symbol,
            interval=interval,
            open_time_ms=open_time_ms,
            close_time_ms=close_time_ms,
            open=float(candle.get("open", 0.0)),
            high=float(candle.get("max", candle.get("high", 0.0))),
            low=float(candle.get("min", candle.get("low", 0.0))),
            close=float(candle.get("close", 0.0)),
            volume=float(candle.get("volume", 0.0)),
            is_closed=exchange_time_ms >= close_time_ms,
            exchange_time_ms=exchange_time_ms,
        )

    def _stream_klines_realtime(
        self,
        symbol: str,
        interval: str,
        interval_seconds: int,
        on_event: ProviderEventCallback,
        stop_event: Event,
        on_status: Optional[ProviderStatusCallback] = None,
    ) -> bool:
        self.connect()
        self._ensure_symbol_available(symbol)
        start_stream = getattr(self._api, "start_candles_stream", None)
        get_stream = getattr(self._api, "get_realtime_candles", None)
        stop_stream = getattr(self._api, "stop_candles_stream", None)
        if not callable(start_stream) or not callable(get_stream):
            return False

        start_stream(symbol, interval_seconds, 40)
        last_emit_signature: tuple[int, float, float, float, float] | None = None
        last_data_ms = int(time.time() * 1000)
        last_connection_check_ms = 0

        if on_status:
            on_status("connected-stream")

        try:
            while not stop_event.is_set():
                now_ms = int(time.time() * 1000)
                stream_data = get_stream(symbol, interval_seconds) or {}

                if isinstance(stream_data, dict) and stream_data:
                    # keys are usually epoch seconds (int/str)
                    entries: List[tuple[int, Dict[str, Any]]] = []
                    for key, value in stream_data.items():
                        try:
                            k = int(key)
                        except Exception:
                            continue
                        if isinstance(value, dict):
                            entries.append((k, value))
                    if entries:
                        latest_key, latest_candle = max(entries, key=lambda item: item[0])
                        if "from" not in latest_candle:
                            latest_candle = dict(latest_candle)
                            latest_candle["from"] = latest_key
                        exchange_ms = self.get_server_time_ms()
                        event = self._build_event_from_candle(
                            symbol=symbol,
                            interval=interval,
                            interval_seconds=interval_seconds,
                            candle=latest_candle,
                            exchange_time_ms=exchange_ms,
                        )
                        signature = (event.open_time_ms, event.close, event.high, event.low, event.volume)
                        if signature != last_emit_signature:
                            on_event(event)
                            last_emit_signature = signature
                        last_data_ms = now_ms

                # If the stream stalls, trigger reconnect.
                if now_ms - last_data_ms > 20_000:
                    raise RuntimeError("iqoption_stream_stalled")

                if now_ms - last_connection_check_ms > 10_000:
                    last_connection_check_ms = now_ms
                    if hasattr(self._api, "check_connect") and not bool(self._api.check_connect()):
                        raise RuntimeError("iqoption_connection_closed")

                stop_event.wait(0.2)
        finally:
            if callable(stop_stream):
                try:
                    stop_stream(symbol, interval_seconds)
                except Exception:
                    pass
        return True

    def _stream_klines_polling(
        self,
        symbol: str,
        interval: str,
        interval_seconds: int,
        on_event: ProviderEventCallback,
        stop_event: Event,
        on_status: Optional[ProviderStatusCallback] = None,
    ) -> None:
        if on_status:
            on_status("polling-fallback")
        self._ensure_symbol_available(symbol)
        last_emit_signature: tuple[int, float, float, float, float] | None = None
        reconnect_backoff_s = 1.0

        while not stop_event.is_set():
            try:
                end_ts = int(self.get_server_time_ms() / 1000)
                candles = self._fetch_candles(
                    symbol=symbol,
                    interval_seconds=interval_seconds,
                    limit=1,
                    end_ts=end_ts,
                    retries=2,
                )
                if not candles:
                    raise RuntimeError("iqoption_empty_candle_payload")

                exchange_ms = self.get_server_time_ms()
                event = self._build_event_from_candle(
                    symbol=symbol,
                    interval=interval,
                    interval_seconds=interval_seconds,
                    candle=candles[-1],
                    exchange_time_ms=exchange_ms,
                )
                signature = (event.open_time_ms, event.close, event.high, event.low, event.volume)
                if signature != last_emit_signature:
                    on_event(event)
                    last_emit_signature = signature
                reconnect_backoff_s = 1.0
            except Exception as exc:
                if on_status:
                    on_status(f"polling-error ({exc})")
                self._logger.warning("IQ Option polling reconnect: %s", exc)
                self._api = None
                stop_event.wait(reconnect_backoff_s)
                reconnect_backoff_s = min(reconnect_backoff_s * 2.0, 20.0)
                continue
            stop_event.wait(self.poll_interval_sec)

    def stream_klines(
        self,
        symbol: str,
        interval: str,
        on_event: ProviderEventCallback,
        stop_event: Event,
        on_status: Optional[ProviderStatusCallback] = None,
    ) -> None:
        interval_seconds = self._normalize_interval_seconds(interval)
        reconnect_backoff_s = 1.0
        while not stop_event.is_set():
            try:
                used_realtime = False
                if self.prefer_realtime_stream:
                    used_realtime = self._stream_klines_realtime(
                        symbol=symbol,
                        interval=interval,
                        interval_seconds=interval_seconds,
                        on_event=on_event,
                        stop_event=stop_event,
                        on_status=on_status,
                    )
                if not used_realtime:
                    self._stream_klines_polling(
                        symbol=symbol,
                        interval=interval,
                        interval_seconds=interval_seconds,
                        on_event=on_event,
                        stop_event=stop_event,
                        on_status=on_status,
                    )
                reconnect_backoff_s = 1.0
            except Exception as exc:
                if on_status:
                    on_status(f"reconnecting ({exc})")
                self._logger.warning("IQ Option stream reconnect: %s", exc)
                self._api = None
                stop_event.wait(reconnect_backoff_s)
                reconnect_backoff_s = min(reconnect_backoff_s * 2.0, 20.0)
                continue
            if stop_event.is_set():
                break
