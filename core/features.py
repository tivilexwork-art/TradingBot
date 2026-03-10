from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Dict

import numpy as np
import pandas as pd


@dataclass
class FeatureBundle:
    frame: pd.DataFrame
    latest: Dict[str, float]


def _ema(series: pd.Series, span: int) -> pd.Series:
    return series.ewm(span=span, adjust=False).mean()


def _rsi(series: pd.Series, period: int = 14) -> pd.Series:
    delta = series.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0, np.nan)
    rsi = 100 - (100 / (1 + rs))
    return rsi.fillna(50)


def _macd(series: pd.Series) -> tuple[pd.Series, pd.Series, pd.Series]:
    ema12 = _ema(series, 12)
    ema26 = _ema(series, 26)
    macd = ema12 - ema26
    signal = _ema(macd, 9)
    hist = macd - signal
    return macd, signal, hist


def _atr(df: pd.DataFrame, period: int = 14) -> pd.Series:
    high_low = df["high"] - df["low"]
    high_close = (df["high"] - df["close"].shift()).abs()
    low_close = (df["low"] - df["close"].shift()).abs()
    tr = pd.concat([high_low, high_close, low_close], axis=1).max(axis=1)
    return tr.rolling(period).mean().bfill()


def _bollinger(series: pd.Series, period: int = 20, n_std: int = 2) -> tuple[pd.Series, pd.Series, pd.Series]:
    ma = series.rolling(period).mean()
    std = series.rolling(period).std()
    upper = ma + n_std * std
    lower = ma - n_std * std
    return ma.bfill(), upper.bfill(), lower.bfill()


def _slope(series: pd.Series, window: int = 5) -> pd.Series:
    values = []
    x = np.arange(window)
    for i in range(len(series)):
        if i < window - 1:
            values.append(np.nan)
            continue
        y = series.iloc[i - window + 1 : i + 1].values
        coef = np.polyfit(x, y, 1)[0]
        values.append(coef)
    return pd.Series(values, index=series.index).fillna(0)


def build_features(df: pd.DataFrame) -> FeatureBundle:
    frame = df.copy()
    for col in ["open", "high", "low", "close", "volume"]:
        frame[col] = frame[col].astype(float)

    frame["ret1"] = frame["close"].pct_change().fillna(0)
    frame["ret3"] = frame["close"].pct_change(3).fillna(0)
    frame["ret5"] = frame["close"].pct_change(5).fillna(0)
    frame["ema9"] = _ema(frame["close"], 9)
    frame["ema21"] = _ema(frame["close"], 21)
    frame["ema50"] = _ema(frame["close"], 50)
    frame["rsi14"] = _rsi(frame["close"], 14)
    macd, signal, hist = _macd(frame["close"])
    frame["macd"] = macd
    frame["macd_signal"] = signal
    frame["macd_hist"] = hist
    frame["atr14"] = _atr(frame, 14)
    bb_mid, bb_upper, bb_lower = _bollinger(frame["close"])
    frame["bb_mid"] = bb_mid
    frame["bb_upper"] = bb_upper
    frame["bb_lower"] = bb_lower
    frame["vol_ma20"] = frame["volume"].rolling(20).mean().bfill()
    frame["volume_ratio"] = frame["volume"] / frame["vol_ma20"].replace(0, np.nan)
    frame["trend_slope_5"] = _slope(frame["close"], 5)
    frame["trend_slope_10"] = _slope(frame["close"], 10)
    frame["body"] = (frame["close"] - frame["open"]).abs()
    frame["range"] = (frame["high"] - frame["low"]).replace(0, np.nan)
    frame["upper_wick"] = frame["high"] - frame[["open", "close"]].max(axis=1)
    frame["lower_wick"] = frame[["open", "close"]].min(axis=1) - frame["low"]
    frame["body_ratio"] = (frame["body"] / frame["range"]).fillna(0)
    frame["dist_to_bb_upper"] = (frame["bb_upper"] - frame["close"]) / frame["close"]
    frame["dist_to_bb_lower"] = (frame["close"] - frame["bb_lower"]) / frame["close"]
    frame["ema_gap"] = (frame["ema9"] - frame["ema21"]) / frame["close"]
    frame["ema_gap_long"] = (frame["ema21"] - frame["ema50"]) / frame["close"]
    frame["atr_pct"] = frame["atr14"] / frame["close"]
    frame = frame.replace([np.inf, -np.inf], np.nan).bfill().fillna(0)

    latest_row = frame.iloc[-1].to_dict()
    latest = {k: float(v) if isinstance(v, (int, float, np.floating)) and not math.isnan(v) else 0.0 for k, v in latest_row.items()}
    return FeatureBundle(frame=frame, latest=latest)
