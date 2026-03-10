from __future__ import annotations

from collections import deque
from statistics import mean
from typing import Deque, Dict, Optional

import numpy as np
import pandas as pd


class IncrementalFeatureEngine:
    def __init__(self, max_window: int = 300) -> None:
        self.max_window = max_window
        self.prices: Deque[float] = deque(maxlen=max_window)
        self.returns: Deque[float] = deque(maxlen=max_window)
        self.ema9: Optional[float] = None
        self.ema21: Optional[float] = None
        self.avg_gain: Optional[float] = None
        self.avg_loss: Optional[float] = None
        self.rsi14: float = 50.0
        self.last_close: Optional[float] = None

    def seed_from_history(self, frame: pd.DataFrame) -> None:
        closes = frame["close"].astype(float).tail(self.max_window).tolist()
        for close in closes:
            self.update_from_price(close)

    @staticmethod
    def _ema(prev_ema: Optional[float], value: float, period: int) -> float:
        alpha = 2.0 / (period + 1.0)
        if prev_ema is None:
            return value
        return prev_ema + alpha * (value - prev_ema)

    def _update_rsi(self, close: float) -> None:
        if self.last_close is None:
            self.rsi14 = 50.0
            return

        delta = close - self.last_close
        gain = max(delta, 0.0)
        loss = max(-delta, 0.0)

        if self.avg_gain is None or self.avg_loss is None:
            self.avg_gain = gain
            self.avg_loss = loss
        else:
            period = 14.0
            self.avg_gain = ((self.avg_gain * (period - 1)) + gain) / period
            self.avg_loss = ((self.avg_loss * (period - 1)) + loss) / period

        if not self.avg_loss:
            self.rsi14 = 100.0
            return
        rs = self.avg_gain / self.avg_loss
        self.rsi14 = 100.0 - (100.0 / (1.0 + rs))

    def _slope(self, window: int = 10) -> float:
        if len(self.prices) < window:
            return 0.0
        y = np.array(list(self.prices)[-window:], dtype=float)
        x = np.arange(window, dtype=float)
        return float(np.polyfit(x, y, 1)[0])

    def update_from_price(self, close: float) -> Dict[str, float]:
        close_value = float(close)
        prev_close = self.last_close
        self.ema9 = self._ema(self.ema9, close_value, 9)
        self.ema21 = self._ema(self.ema21, close_value, 21)
        self._update_rsi(close_value)

        self.prices.append(close_value)
        if prev_close not in (None, 0):
            self.returns.append((close_value - prev_close) / prev_close)

        momentum = 0.0 if prev_close is None else close_value - prev_close
        volatility = float(np.std(self.returns)) if self.returns else 0.0
        avg_move = float(mean(abs(x) for x in self.returns)) if self.returns else 0.0
        slope = self._slope(10)
        self.last_close = close_value

        return {
            "ema9_inc": float(self.ema9 or close_value),
            "ema21_inc": float(self.ema21 or close_value),
            "rsi14_inc": float(self.rsi14),
            "momentum_inc": float(momentum),
            "slope10_inc": float(slope),
            "volatility_inc": float(volatility),
            "avg_move_inc": float(avg_move),
        }
