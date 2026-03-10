from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

import pandas as pd

from providers.base_provider import StreamKlineEvent


@dataclass
class LiveCandle:
    open_time_ms: int
    close_time_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    is_closed: bool = False

    def to_row(self) -> dict:
        return {
            "timestamp": pd.to_datetime(self.open_time_ms, unit="ms", utc=True),
            "open": float(self.open),
            "high": float(self.high),
            "low": float(self.low),
            "close": float(self.close),
            "volume": float(self.volume),
        }


class CandleBuilder:
    def __init__(self) -> None:
        self.current: Optional[LiveCandle] = None

    def ingest(self, event: StreamKlineEvent) -> tuple[Optional[LiveCandle], bool]:
        """
        Returns (closed_candle, opened_new_candle).
        """
        closed_candle: Optional[LiveCandle] = None
        opened_new_candle = False

        incoming = LiveCandle(
            open_time_ms=int(event.open_time_ms),
            close_time_ms=int(event.close_time_ms),
            open=float(event.open),
            high=float(event.high),
            low=float(event.low),
            close=float(event.close),
            volume=float(event.volume),
            is_closed=bool(event.is_closed),
        )

        if self.current is None:
            self.current = incoming
            return None, True

        if incoming.open_time_ms != self.current.open_time_ms:
            closed_candle = LiveCandle(
                open_time_ms=self.current.open_time_ms,
                close_time_ms=self.current.close_time_ms,
                open=self.current.open,
                high=self.current.high,
                low=self.current.low,
                close=self.current.close,
                volume=self.current.volume,
                is_closed=True,
            )
            self.current = incoming
            opened_new_candle = True
            return closed_candle, opened_new_candle

        self.current.high = max(self.current.high, incoming.high, incoming.close)
        self.current.low = min(self.current.low, incoming.low, incoming.close)
        self.current.close = incoming.close
        self.current.volume = incoming.volume
        self.current.close_time_ms = incoming.close_time_ms
        self.current.is_closed = incoming.is_closed
        return None, opened_new_candle
