from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from statistics import mean
from typing import Deque, Dict, Optional


@dataclass
class LatencySample:
    tick_received_time_ms: int
    local_time_ms: int
    exchange_time_ms: Optional[int]
    candle_open_time_ms: int
    candle_close_time_ms: int
    data_delay_ms: Optional[int]
    queue_delay_ms: Optional[int]
    processing_delay_ms: Optional[int]
    websocket_delay_estimate_ms: Optional[int]


class LatencyTracker:
    def __init__(self, max_samples: int = 400) -> None:
        self.samples: Deque[LatencySample] = deque(maxlen=max_samples)
        self.last_market_metrics: Dict[str, Optional[float]] = {
            "tick_received_time_ms": None,
            "local_time_ms": None,
            "exchange_time_ms": None,
            "candle_open_time_ms": None,
            "candle_close_time_ms": None,
            "data_delay_ms": None,
            "queue_delay_ms": None,
            "processing_delay_ms": None,
            "websocket_delay_estimate_ms": None,
        }
        self.last_signal_metrics: Dict[str, Optional[float]] = {
            "signal_generated_time_ms": None,
            "lead_time_before_close_ms": None,
            "candle_close_time_ms": None,
            "data_delay_ms": None,
            "processing_delay_ms": None,
            "websocket_delay_estimate_ms": None,
        }

    def record_market_event(
        self,
        local_received_ms: int,
        local_processed_ms: int,
        exchange_time_ms: Optional[int],
        candle_open_time_ms: int,
        candle_close_time_ms: int,
    ) -> None:
        queue_delay = max(0, local_processed_ms - local_received_ms)
        data_delay = None
        if exchange_time_ms is not None and exchange_time_ms > 0:
            data_delay = max(0, local_received_ms - exchange_time_ms)
        processing_delay = max(0, local_processed_ms - local_received_ms)
        websocket_delay = None
        if data_delay is not None:
            websocket_delay = max(0, data_delay + queue_delay)

        sample = LatencySample(
            tick_received_time_ms=local_received_ms,
            local_time_ms=local_processed_ms,
            exchange_time_ms=exchange_time_ms,
            candle_open_time_ms=candle_open_time_ms,
            candle_close_time_ms=candle_close_time_ms,
            data_delay_ms=data_delay,
            queue_delay_ms=queue_delay,
            processing_delay_ms=processing_delay,
            websocket_delay_estimate_ms=websocket_delay,
        )
        self.samples.append(sample)
        self.last_market_metrics = {
            "tick_received_time_ms": float(sample.tick_received_time_ms),
            "local_time_ms": float(sample.local_time_ms),
            "exchange_time_ms": float(sample.exchange_time_ms) if sample.exchange_time_ms is not None else None,
            "candle_open_time_ms": float(sample.candle_open_time_ms),
            "candle_close_time_ms": float(sample.candle_close_time_ms),
            "data_delay_ms": float(sample.data_delay_ms) if sample.data_delay_ms is not None else None,
            "queue_delay_ms": float(sample.queue_delay_ms) if sample.queue_delay_ms is not None else None,
            "processing_delay_ms": float(sample.processing_delay_ms) if sample.processing_delay_ms is not None else None,
            "websocket_delay_estimate_ms": float(sample.websocket_delay_estimate_ms)
            if sample.websocket_delay_estimate_ms is not None
            else None,
        }

    def record_signal(
        self,
        signal_generated_time_ms: int,
        candle_close_time_ms: int,
        exchange_now_ms: int,
    ) -> None:
        lead_ms = candle_close_time_ms - exchange_now_ms
        latest_delay = self.samples[-1].data_delay_ms if self.samples else None
        latest_processing = self.samples[-1].processing_delay_ms if self.samples else None
        latest_ws_delay = self.samples[-1].websocket_delay_estimate_ms if self.samples else None
        self.last_signal_metrics = {
            "signal_generated_time_ms": float(signal_generated_time_ms),
            "lead_time_before_close_ms": float(lead_ms),
            "candle_close_time_ms": float(candle_close_time_ms),
            "data_delay_ms": float(latest_delay) if latest_delay is not None else None,
            "processing_delay_ms": float(latest_processing) if latest_processing is not None else None,
            "websocket_delay_estimate_ms": float(latest_ws_delay) if latest_ws_delay is not None else None,
        }

    def summary(self) -> Dict[str, Optional[float]]:
        delays = [s.data_delay_ms for s in self.samples if s.data_delay_ms is not None]
        queue = [s.queue_delay_ms for s in self.samples if s.queue_delay_ms is not None]
        processing = [s.processing_delay_ms for s in self.samples if s.processing_delay_ms is not None]
        ws = [s.websocket_delay_estimate_ms for s in self.samples if s.websocket_delay_estimate_ms is not None]
        avg_delay = float(mean(delays)) if delays else None
        max_delay = float(max(delays)) if delays else None
        avg_queue = float(mean(queue)) if queue else None
        avg_processing = float(mean(processing)) if processing else None
        avg_ws = float(mean(ws)) if ws else None
        return {
            "avg_data_delay_ms": avg_delay,
            "max_data_delay_ms": max_delay,
            "avg_queue_delay_ms": avg_queue,
            "avg_processing_delay_ms": avg_processing,
            "avg_websocket_delay_estimate_ms": avg_ws,
            "samples": float(len(self.samples)),
            "last_market": self.last_market_metrics,
            **self.last_signal_metrics,
        }
