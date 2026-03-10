from __future__ import annotations

from pathlib import Path
from typing import List

import joblib
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import classification_report
from sklearn.model_selection import train_test_split

from core.features import build_features


FEATURE_COLUMNS: List[str] = [
    "ret1", "ret3", "ret5", "ema_gap", "ema_gap_long", "rsi14", "macd", "macd_signal",
    "macd_hist", "atr_pct", "volume_ratio", "trend_slope_5", "trend_slope_10", "body_ratio",
    "dist_to_bb_upper", "dist_to_bb_lower",
]


def train_from_csv(csv_path: str, horizon: int = 1, out_path: str = "data/model.joblib") -> str:
    df = pd.read_csv(csv_path)
    bundle = build_features(df)
    feat_df = bundle.frame.copy()
    feat_df["target"] = (feat_df["close"].shift(-horizon) > feat_df["close"]).astype(int)
    feat_df = feat_df.iloc[:-horizon].copy()

    X = feat_df[FEATURE_COLUMNS]
    y = feat_df["target"]
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, shuffle=False)

    model = RandomForestClassifier(
        n_estimators=300,
        max_depth=8,
        min_samples_leaf=8,
        random_state=42,
        n_jobs=-1,
    )
    model.fit(X_train, y_train)
    preds = model.predict(X_test)
    report = classification_report(y_test, preds)

    Path(out_path).parent.mkdir(parents=True, exist_ok=True)
    joblib.dump({"model": model, "features": FEATURE_COLUMNS, "report": report}, out_path)
    return report
