from __future__ import annotations

import time


class TimeSync:
    def __init__(self, alpha: float = 0.2) -> None:
        self.alpha = alpha
        self._offset_ms = 0.0
        self._initialized = False

    def sync(self, exchange_time_ms: int, local_time_ms: int | None = None) -> float:
        local_ms = local_time_ms if local_time_ms is not None else int(time.time() * 1000)
        sample_offset = float(exchange_time_ms - local_ms)
        if not self._initialized:
            self._offset_ms = sample_offset
            self._initialized = True
        else:
            self._offset_ms = (1.0 - self.alpha) * self._offset_ms + self.alpha * sample_offset
        return self._offset_ms

    @property
    def offset_ms(self) -> float:
        return self._offset_ms

    def exchange_now_ms(self) -> int:
        return int(time.time() * 1000 + self._offset_ms)
