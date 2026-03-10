from __future__ import annotations

import json
import math
import sqlite3
from pathlib import Path
from typing import Any, Dict, Optional

import pandas as pd


class Storage:
    def __init__(self, db_path: str = "data/market_bot.db") -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _ensure_column(self, conn: sqlite3.Connection, table: str, column: str, ddl: str) -> None:
        info = conn.execute(f"PRAGMA table_info({table})").fetchall()
        existing = {row[1] for row in info}
        if column not in existing:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {ddl}")

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS signal_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                    provider TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    interval TEXT NOT NULL,
                    stage TEXT NOT NULL,
                    candle_open_time_ms INTEGER NOT NULL,
                    candle_close_time_ms INTEGER NOT NULL,
                    signal_generated_time_ms INTEGER NOT NULL,
                    next_prediction TEXT NOT NULL,
                    final_prediction TEXT,
                    directional_bias TEXT,
                    confidence REAL NOT NULL,
                    analysis_confidence REAL,
                    confidence_score REAL,
                    entry_score REAL,
                    tradable_now INTEGER,
                    market_quality REAL,
                    setup_quality REAL,
                    current_candle_bias TEXT,
                    market_regime TEXT,
                    volatility_regime TEXT,
                    momentum REAL,
                    bull_ratio_24h REAL,
                    volatility_24h REAL,
                    lead_time_before_close_ms REAL,
                    data_delay_ms REAL,
                    processing_delay_ms REAL,
                    websocket_delay_estimate_ms REAL,
                    target_candle_open_time_ms INTEGER,
                    target_candle_close_time_ms INTEGER,
                    outcome_label TEXT,
                    is_win INTEGER,
                    pnl REAL,
                    evaluated_at_ms INTEGER,
                    sample_size INTEGER,
                    reasons_json TEXT,
                    raw_reasons_json TEXT,
                    risks_json TEXT,
                    risk_penalties_json TEXT,
                    blocked_by_json TEXT,
                    avoid_conditions_json TEXT,
                    threshold_used_json TEXT,
                    profitability_filter_state_json TEXT,
                    recommendation_json TEXT,
                    summary_for_trader TEXT,
                    recommended_action TEXT,
                    latency_json TEXT,
                    context_json TEXT
                )
                """
            )

            migrations = {
                "final_prediction": "TEXT",
                "directional_bias": "TEXT",
                "analysis_confidence": "REAL",
                "entry_score": "REAL",
                "tradable_now": "INTEGER",
                "market_quality": "REAL",
                "setup_quality": "REAL",
                "current_candle_bias": "TEXT",
                "market_regime": "TEXT",
                "volatility_regime": "TEXT",
                "momentum": "REAL",
                "bull_ratio_24h": "REAL",
                "volatility_24h": "REAL",
                "lead_time_before_close_ms": "REAL",
                "data_delay_ms": "REAL",
                "processing_delay_ms": "REAL",
                "websocket_delay_estimate_ms": "REAL",
                "target_candle_open_time_ms": "INTEGER",
                "target_candle_close_time_ms": "INTEGER",
                "outcome_label": "TEXT",
                "is_win": "INTEGER",
                "pnl": "REAL",
                "evaluated_at_ms": "INTEGER",
                "sample_size": "INTEGER",
                "reasons_json": "TEXT",
                "raw_reasons_json": "TEXT",
                "risks_json": "TEXT",
                "risk_penalties_json": "TEXT",
                "blocked_by_json": "TEXT",
                "avoid_conditions_json": "TEXT",
                "threshold_used_json": "TEXT",
                "profitability_filter_state_json": "TEXT",
                "recommendation_json": "TEXT",
                "summary_for_trader": "TEXT",
                "recommended_action": "TEXT",
                "latency_json": "TEXT",
                "context_json": "TEXT",
            }
            for col, ddl in migrations.items():
                self._ensure_column(conn, "signal_events", col, ddl)

            conn.commit()

    def _normalize_json(self, value: Any) -> Any:
        if isinstance(value, dict):
            return {str(k): self._normalize_json(v) for k, v in value.items()}
        if isinstance(value, (list, tuple, set)):
            return [self._normalize_json(v) for v in value]
        if isinstance(value, float):
            if math.isnan(value) or math.isinf(value):
                return None
            return value
        return value

    def _dumps(self, value: Any) -> str:
        return json.dumps(self._normalize_json(value), ensure_ascii=False, default=str)

    def save_signal_event(self, payload: Dict[str, Any]) -> int:
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO signal_events (
                    provider, symbol, interval, stage, candle_open_time_ms,
                    candle_close_time_ms, signal_generated_time_ms, next_prediction,
                    final_prediction, directional_bias, confidence, analysis_confidence,
                    confidence_score, entry_score, tradable_now, market_quality,
                    setup_quality, current_candle_bias, market_regime, volatility_regime,
                    momentum, bull_ratio_24h, volatility_24h, lead_time_before_close_ms,
                    data_delay_ms, processing_delay_ms, websocket_delay_estimate_ms,
                    target_candle_open_time_ms, target_candle_close_time_ms,
                    outcome_label, is_win, pnl, evaluated_at_ms, sample_size,
                    reasons_json, raw_reasons_json, risks_json, risk_penalties_json,
                    blocked_by_json, avoid_conditions_json, threshold_used_json,
                    profitability_filter_state_json, recommendation_json,
                    summary_for_trader, recommended_action, latency_json, context_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    payload["provider"],
                    payload["symbol"],
                    payload["interval"],
                    payload["stage"],
                    payload["candle_open_time_ms"],
                    payload["candle_close_time_ms"],
                    payload["signal_generated_time_ms"],
                    payload["next_prediction"],
                    payload.get("final_prediction"),
                    payload.get("directional_bias"),
                    payload.get("confidence", 0.0),
                    payload.get("analysis_confidence"),
                    payload.get("confidence_score"),
                    payload.get("entry_score"),
                    payload.get("tradable_now"),
                    payload.get("market_quality"),
                    payload.get("setup_quality"),
                    payload.get("current_candle_bias"),
                    payload.get("market_regime"),
                    payload.get("volatility_regime"),
                    payload.get("momentum"),
                    payload.get("bull_ratio_24h"),
                    payload.get("volatility_24h"),
                    payload.get("lead_time_before_close_ms"),
                    payload.get("data_delay_ms"),
                    payload.get("processing_delay_ms"),
                    payload.get("websocket_delay_estimate_ms"),
                    payload.get("target_candle_open_time_ms"),
                    payload.get("target_candle_close_time_ms"),
                    payload.get("outcome_label"),
                    payload.get("is_win"),
                    payload.get("pnl"),
                    payload.get("evaluated_at_ms"),
                    payload.get("sample_size"),
                    self._dumps(payload.get("reasons", [])),
                    self._dumps(payload.get("raw_reasons", payload.get("reasons", []))),
                    self._dumps(payload.get("risks", [])),
                    self._dumps(payload.get("risk_penalties", [])),
                    self._dumps(payload.get("blocked_by", [])),
                    self._dumps(payload.get("avoid_conditions", payload.get("blocked_by", []))),
                    self._dumps(payload.get("threshold_used", {})),
                    self._dumps(payload.get("profitability_filter_state", {})),
                    self._dumps(payload.get("recommendation", {})),
                    payload.get("summary_for_trader"),
                    payload.get("recommended_action"),
                    self._dumps(payload.get("latency", {})),
                    self._dumps(payload.get("context", {})),
                ),
            )
            conn.commit()
            return int(cur.lastrowid)

    def mark_signal_outcome(
        self,
        signal_event_id: int,
        target_candle_close_time_ms: int,
        outcome_label: str,
        is_win: Optional[int],
        pnl: float,
        evaluated_at_ms: int,
    ) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE signal_events
                SET
                    target_candle_close_time_ms = ?,
                    outcome_label = ?,
                    is_win = ?,
                    pnl = ?,
                    evaluated_at_ms = ?
                WHERE id = ?
                """,
                (
                    int(target_candle_close_time_ms),
                    outcome_label,
                    is_win,
                    float(pnl),
                    int(evaluated_at_ms),
                    int(signal_event_id),
                ),
            )
            conn.commit()

    def load_signal_events_df(self, limit: int = 5000) -> pd.DataFrame:
        with self._connect() as conn:
            return pd.read_sql_query(
                """
                SELECT *
                FROM signal_events
                ORDER BY id DESC
                LIMIT ?
                """,
                conn,
                params=(limit,),
            )
