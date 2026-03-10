from __future__ import annotations

from typing import Dict, List

import pandas as pd


def classify_volatility_regime(volatility: float) -> str:
    if volatility >= 0.004:
        return "high"
    if volatility >= 0.002:
        return "medium"
    return "low"


def classify_market_regime_24h(
    volatility: float,
    avg_move: float,
    bull_ratio: float,
    close_position_mean: float,
    reversal_rate: float,
) -> str:
    trend_bias = bull_ratio - 0.5
    trend_strength = abs(trend_bias)
    vol_regime = classify_volatility_regime(volatility)

    if vol_regime == "high" and trend_strength < 0.06:
        return "choppy"
    if vol_regime == "low" and avg_move < 0.001:
        return "slow"
    if trend_strength < 0.05 and avg_move < 0.0016:
        return "lateral"
    if reversal_rate > 0.58:
        return "reversal-risk"
    if vol_regime == "high" and close_position_mean > 0.82:
        return "breakout-risk"
    if bull_ratio >= 0.58:
        return "bullish"
    if bull_ratio <= 0.42:
        return "bearish"
    if vol_regime == "high":
        return "volatile"
    return "neutral"


def _hour_buckets(hourly_pattern: Dict[int, float], top_n: int = 4) -> tuple[List[int], List[int]]:
    if not hourly_pattern:
        return [], []
    ranked = sorted(hourly_pattern.items(), key=lambda kv: kv[1], reverse=True)
    best = [int(h) for h, _ in ranked[:top_n]]
    worst = [int(h) for h, _ in ranked[-top_n:]]
    return best, worst


def analyze_last_24h(df: pd.DataFrame) -> dict:
    if len(df) == 0:
        return {}

    frame = df.copy().sort_values("timestamp").reset_index(drop=True)
    frame["return"] = frame["close"].pct_change()
    frame["abs_return"] = frame["return"].abs()
    frame["bull"] = (frame["close"] > frame["open"]).astype(int)
    frame["bear"] = (frame["close"] < frame["open"]).astype(int)
    frame["direction"] = frame["return"].apply(lambda x: 1 if x > 0 else (-1 if x < 0 else 0))
    frame["prev_direction"] = frame["direction"].shift(1)
    frame["reversal_flag"] = ((frame["direction"] * frame["prev_direction"]) < 0).astype(int)

    rng = (frame["high"] - frame["low"]).replace(0, pd.NA)
    frame["close_position_in_range"] = ((frame["close"] - frame["low"]) / rng).fillna(0.5).clip(0.0, 1.0)

    volatility = float(frame["return"].std())
    avg_move = float(frame["abs_return"].mean())
    bull_ratio = float(frame["bull"].mean())
    bear_ratio = float(frame["bear"].mean())
    reversal_rate = float(frame["reversal_flag"].mean())
    close_position_mean = float(frame["close_position_in_range"].mean())

    frame["hour"] = frame["timestamp"].dt.hour
    hourly_pattern_raw = frame.groupby("hour")["return"].mean().to_dict()
    hourly_pattern = {str(int(k)): float(v) for k, v in hourly_pattern_raw.items()}
    best_hours, worst_hours = _hour_buckets(hourly_pattern, top_n=4)

    volatility_regime = classify_volatility_regime(volatility)
    market_regime_24h = classify_market_regime_24h(
        volatility=volatility,
        avg_move=avg_move,
        bull_ratio=bull_ratio,
        close_position_mean=close_position_mean,
        reversal_rate=reversal_rate,
    )

    continuation_bias = float((frame["direction"] == frame["prev_direction"]).mean())

    return {
        "volatility_24h": volatility,
        "avg_move_24h": avg_move,
        "bull_ratio_24h": bull_ratio,
        "bear_ratio_24h": bear_ratio,
        "hourly_pattern": hourly_pattern,
        "best_hours": best_hours,
        "worst_hours": worst_hours,
        "volatility_regime": volatility_regime,
        "market_regime_24h": market_regime_24h,
        "continuation_bias_24h": continuation_bias,
        "reversal_rate_24h": reversal_rate,
        "close_position_mean_24h": close_position_mean,
    }
