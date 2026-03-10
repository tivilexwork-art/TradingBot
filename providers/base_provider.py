from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from threading import Event
from typing import Callable, List, Optional

import pandas as pd


@dataclass
class StreamKlineEvent:
    provider: str
    symbol: str
    interval: str
    open_time_ms: int
    close_time_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    is_closed: bool
    exchange_time_ms: Optional[int] = None


ProviderStatusCallback = Callable[[str], None]
ProviderEventCallback = Callable[[StreamKlineEvent], None]


class MarketProvider(ABC):
    name: str

    @abstractmethod
    def get_symbols(self) -> List[str]:
        raise NotImplementedError

    @abstractmethod
    def get_historical_klines(self, symbol: str, interval: str, limit: int = 500) -> pd.DataFrame:
        raise NotImplementedError

    @abstractmethod
    def get_server_time_ms(self) -> int:
        raise NotImplementedError

    def get_server_time(self) -> int:
        # Compatibility alias for architectures that expect this name.
        return self.get_server_time_ms()

    @abstractmethod
    def stream_klines(
        self,
        symbol: str,
        interval: str,
        on_event: ProviderEventCallback,
        stop_event: Event,
        on_status: Optional[ProviderStatusCallback] = None,
    ) -> None:
        """
        Blocking streaming loop. Expected to run in a background thread.
        Must return when stop_event is set.
        """
        raise NotImplementedError

    def connect_websocket(
        self,
        symbol: str,
        interval: str,
        on_event: ProviderEventCallback,
        stop_event: Event,
        on_status: Optional[ProviderStatusCallback] = None,
    ) -> None:
        # Compatibility alias for architectures that expect this name.
        self.stream_klines(
            symbol=symbol,
            interval=interval,
            on_event=on_event,
            stop_event=stop_event,
            on_status=on_status,
        )

    def subscribe_ticks_or_klines(
        self,
        symbol: str,
        interval: str,
        on_event: ProviderEventCallback,
        stop_event: Event,
        on_status: Optional[ProviderStatusCallback] = None,
    ) -> None:
        # Compatibility alias for architectures that expect this name.
        self.stream_klines(
            symbol=symbol,
            interval=interval,
            on_event=on_event,
            stop_event=stop_event,
            on_status=on_status,
        )
