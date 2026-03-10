from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List

import pandas as pd


def _max_streak(series: pd.Series, target: int) -> int:
    best = 0
    curr = 0
    for value in series.tolist():
        if int(value) == target:
            curr += 1
            best = max(best, curr)
        else:
            curr = 0
    return best


def _group_performance(df: pd.DataFrame, group_col: str) -> pd.DataFrame:
    grouped = (
        df.groupby(group_col, dropna=False)
        .agg(
            trades=("is_win", "count"),
            wins=("is_win", "sum"),
            pnl=("pnl", "sum"),
            avg_confidence=("confidence", "mean"),
        )
        .reset_index()
    )
    grouped["winrate"] = grouped["wins"] / grouped["trades"].replace(0, pd.NA)
    return grouped.sort_values(["winrate", "trades"], ascending=[False, False]).reset_index(drop=True)


@dataclass
class PerformanceDashboard:
    overall: Dict
    best_assets: List[Dict]
    best_hours: List[Dict]
    best_timeframes: List[Dict]
    worst_conditions: List[Dict]
    by_asset: List[Dict]
    by_provider: List[Dict]
    by_hour: List[Dict]
    by_timeframe: List[Dict]
    by_volatility: List[Dict]
    by_market_regime: List[Dict]
    by_confidence: List[Dict]
    by_signal_type: List[Dict]
    provider_asset_rankings: Dict[str, List[Dict]]

    def to_dict(self) -> Dict:
        return {
            "overall": self.overall,
            "best_assets": self.best_assets,
            "best_hours": self.best_hours,
            "best_timeframes": self.best_timeframes,
            "worst_conditions": self.worst_conditions,
            "by_asset": self.by_asset,
            "by_provider": self.by_provider,
            "by_hour": self.by_hour,
            "by_timeframe": self.by_timeframe,
            "by_volatility": self.by_volatility,
            "by_market_regime": self.by_market_regime,
            "by_confidence": self.by_confidence,
            "by_signal_type": self.by_signal_type,
            "provider_asset_rankings": self.provider_asset_rankings,
        }


class PerformanceAnalytics:
    def __init__(self, min_samples: int = 8) -> None:
        self.min_samples = min_samples

    def _prepare(self, events_df: pd.DataFrame) -> pd.DataFrame:
        if events_df.empty:
            return events_df
        df = events_df.copy()
        df = df[df["stage"] == "final"].copy()
        df = df[df["next_prediction"].isin(["CALL", "PUT"])].copy()
        df = df[df["outcome_label"].isin(["WIN", "LOSS"])].copy()
        if df.empty:
            return df

        df["is_win"] = df["is_win"].fillna(0).astype(int)
        df["pnl"] = df["pnl"].fillna(0.0).astype(float)
        df["confidence"] = df["confidence"].fillna(0.0).astype(float)
        df["signal_generated_at"] = pd.to_datetime(df["signal_generated_time_ms"], unit="ms", utc=True)
        df["hour_utc"] = df["signal_generated_at"].dt.hour
        df["volatility_regime"] = df["volatility_regime"].fillna("unknown")
        df["market_regime"] = df["market_regime"].fillna("unknown")
        df["confidence_bucket"] = pd.cut(
            df["confidence"],
            bins=[-0.01, 0.55, 0.65, 0.75, 1.0],
            labels=["low", "mid", "good", "high"],
        ).astype(str)
        return df.sort_values("signal_generated_time_ms")

    def compute(self, events_df: pd.DataFrame) -> PerformanceDashboard:
        df = self._prepare(events_df)
        if df.empty:
            empty = []
            return PerformanceDashboard(
                overall={
                    "total_trades": 0,
                    "wins": 0,
                    "losses": 0,
                    "winrate": 0.0,
                    "expected_value": 0.0,
                    "profit_factor": 0.0,
                    "max_winning_streak": 0,
                    "max_losing_streak": 0,
                    "approx_drawdown": 0.0,
                },
                best_assets=empty,
                best_hours=empty,
                best_timeframes=empty,
                worst_conditions=empty,
                by_asset=empty,
                by_provider=empty,
                by_hour=empty,
                by_timeframe=empty,
                by_volatility=empty,
                by_market_regime=empty,
                by_confidence=empty,
                by_signal_type=empty,
                provider_asset_rankings={},
            )

        wins = int(df["is_win"].sum())
        total = int(len(df))
        losses = total - wins
        winrate = wins / max(total, 1)
        pnl = df["pnl"].astype(float)
        expected_value = float(pnl.mean()) if total else 0.0
        gross_profit = float(pnl[pnl > 0].sum())
        gross_loss = abs(float(pnl[pnl < 0].sum()))
        profit_factor = gross_profit / gross_loss if gross_loss > 0 else float(gross_profit > 0) * 999.0
        cum = pnl.cumsum()
        peak = cum.cummax()
        drawdown = float((peak - cum).max()) if not cum.empty else 0.0

        by_asset = _group_performance(df, "symbol")
        by_provider = _group_performance(df, "provider")
        by_hour = _group_performance(df, "hour_utc")
        by_timeframe = _group_performance(df, "interval")
        by_volatility = _group_performance(df, "volatility_regime")
        by_regime = _group_performance(df, "market_regime")
        by_conf = _group_performance(df, "confidence_bucket")
        by_signal = _group_performance(df, "next_prediction")
        provider_rankings = self._provider_asset_rankings(events_df)

        def best_rows(table: pd.DataFrame, n: int = 5) -> List[Dict]:
            if table.empty:
                return []
            filtered = table[table["trades"] >= self.min_samples].copy()
            if filtered.empty:
                filtered = table.copy()
            return filtered.head(n).to_dict(orient="records")

        def worst_condition_rows() -> List[Dict]:
            table = by_regime.copy()
            if table.empty:
                return []
            table = table.sort_values(["winrate", "trades"], ascending=[True, False])
            return table.head(5).to_dict(orient="records")

        return PerformanceDashboard(
            overall={
                "total_trades": total,
                "wins": wins,
                "losses": losses,
                "winrate": round(winrate, 4),
                "expected_value": round(expected_value, 5),
                "profit_factor": round(profit_factor, 5),
                "max_winning_streak": _max_streak(df["is_win"], 1),
                "max_losing_streak": _max_streak(df["is_win"], 0),
                "approx_drawdown": round(drawdown, 5),
            },
            best_assets=best_rows(by_asset),
            best_hours=best_rows(by_hour),
            best_timeframes=best_rows(by_timeframe),
            worst_conditions=worst_condition_rows(),
            by_asset=by_asset.to_dict(orient="records"),
            by_provider=by_provider.to_dict(orient="records"),
            by_hour=by_hour.to_dict(orient="records"),
            by_timeframe=by_timeframe.to_dict(orient="records"),
            by_volatility=by_volatility.to_dict(orient="records"),
            by_market_regime=by_regime.to_dict(orient="records"),
            by_confidence=by_conf.to_dict(orient="records"),
            by_signal_type=by_signal.to_dict(orient="records"),
            provider_asset_rankings=provider_rankings,
        )

    def _provider_asset_rankings(self, events_df: pd.DataFrame, top_n: int = 10) -> Dict[str, List[Dict]]:
        if events_df.empty:
            return {}

        frame = events_df.copy()
        frame = frame[frame["stage"] == "final"].copy()
        if frame.empty:
            return {}

        closed = frame[frame["outcome_label"].isin(["WIN", "LOSS"])].copy()
        if closed.empty:
            # Keep at least recently active assets when still no outcomes.
            providers = sorted(frame["provider"].dropna().astype(str).unique().tolist())
            return {provider: [] for provider in providers}

        closed["is_win"] = closed["is_win"].fillna(0).astype(int)
        closed["pnl"] = closed["pnl"].fillna(0.0).astype(float)

        grouped = (
            closed.groupby(["provider", "symbol", "interval"], dropna=False)
            .agg(
                total_signals=("is_win", "count"),
                wins=("is_win", "sum"),
                pnl=("pnl", "sum"),
                last_signal_ms=("signal_generated_time_ms", "max"),
            )
            .reset_index()
        )
        grouped["losses"] = grouped["total_signals"] - grouped["wins"]
        grouped["winrate"] = grouped["wins"] / grouped["total_signals"].replace(0, pd.NA)

        prior_weight = 20.0
        grouped["adjusted_winrate"] = (
            grouped["wins"] + (0.5 * prior_weight)
        ) / (grouped["total_signals"] + prior_weight)
        grouped["sample_size_score"] = (grouped["total_signals"] / 120.0).clip(lower=0.0, upper=1.0)
        grouped["pnl_per_trade"] = grouped["pnl"] / grouped["total_signals"].replace(0, pd.NA)
        grouped["pnl_score"] = ((grouped["pnl_per_trade"].fillna(0.0) + 1.0) / 2.0).clip(lower=0.0, upper=1.0)
        grouped["profitability_score"] = (
            (grouped["adjusted_winrate"] * 0.70)
            + (grouped["sample_size_score"] * 0.20)
            + (grouped["pnl_score"] * 0.10)
        ) * 100.0

        latest = (
            frame.sort_values("signal_generated_time_ms")
            .groupby(["provider", "symbol", "interval"], dropna=False)
            .tail(1)[
                [
                    "provider",
                    "symbol",
                    "interval",
                    "market_regime",
                    "volatility_regime",
                    "tradable_now",
                    "market_quality",
                    "summary_for_trader",
                ]
            ]
            .rename(columns={"market_quality": "current_market_quality"})
        )

        merged = grouped.merge(latest, on=["provider", "symbol", "interval"], how="left")
        merged["current_tradability"] = merged["tradable_now"].fillna(0).astype(int).map({1: "operable", 0: "esperar"})
        merged["sample_note"] = merged["total_signals"].apply(
            lambda n: "histórico insuficiente" if n < 30 else ("ranking provisional" if n < 100 else "evidencia suficiente")
        )
        merged["profitability_score"] = merged["profitability_score"].clip(lower=0.0, upper=100.0)

        rankings: Dict[str, List[Dict]] = {}
        for provider in sorted(merged["provider"].dropna().astype(str).unique().tolist()):
            provider_rows = merged[merged["provider"] == provider].copy()
            provider_rows = provider_rows.sort_values(
                ["profitability_score", "total_signals", "adjusted_winrate"],
                ascending=[False, False, False],
            ).head(top_n)
            rankings[provider] = [
                {
                    "provider": str(row["provider"]),
                    "asset": str(row["symbol"]),
                    "timeframe": str(row["interval"]),
                    "total_signals": int(row["total_signals"]),
                    "wins": int(row["wins"]),
                    "losses": int(row["losses"]),
                    "winrate": round(float(row["winrate"]), 4),
                    "adjusted_winrate": round(float(row["adjusted_winrate"]), 4),
                    "sample_size_score": round(float(row["sample_size_score"]) * 100.0, 2),
                    "profitability_score": round(float(row["profitability_score"]), 2),
                    "current_market_quality": round(
                        float(row["current_market_quality"]) if pd.notna(row["current_market_quality"]) else 0.0, 2
                    ),
                    "current_volatility_regime": str(row["volatility_regime"] or "unknown"),
                    "current_market_regime": str(row["market_regime"] or "unknown"),
                    "current_tradability": str(row["current_tradability"]),
                    "sample_note": str(row["sample_note"]),
                    "summary_for_trader": str(row["summary_for_trader"] or ""),
                    "last_signal_ms": int(row["last_signal_ms"]),
                }
                for _, row in provider_rows.iterrows()
            ]
        return rankings
