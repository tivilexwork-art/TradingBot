from __future__ import annotations

from typing import Any, Dict, List

import pandas as pd

from core.performance_analytics import PerformanceAnalytics


class RecommendationEngine:
    def __init__(self, min_entry_score: float = 0.55, min_samples: int = 8) -> None:
        self.min_entry_score = min_entry_score
        self.min_samples = min_samples
        self.analytics = PerformanceAnalytics(min_samples=min_samples)

    @staticmethod
    def _hour_ranges(hours: List[Dict[str, Any]]) -> List[str]:
        ranges: List[str] = []
        for item in hours:
            hour = int(item.get("hour_utc", 0))
            ranges.append(f"{hour:02d}:00-{(hour + 1) % 24:02d}:00 UTC")
        return ranges

    @staticmethod
    def _values(rows: List[Dict[str, Any]], key: str) -> List[str]:
        values = []
        for item in rows:
            if key in item:
                values.append(str(item[key]))
        return values

    def _segment_stats(
        self,
        df: pd.DataFrame,
        symbol: str,
        interval: str,
        hour_utc: int,
        volatility_regime: str,
    ) -> Dict[str, float]:
        if df.empty:
            return {"trades": 0.0, "winrate": 0.0, "pnl": 0.0}

        subset = df[
            (df["symbol"] == symbol)
            & (df["interval"] == interval)
            & (df["hour_utc"] == hour_utc)
            & (df["volatility_regime"] == volatility_regime)
        ]
        if subset.empty:
            return {"trades": 0.0, "winrate": 0.0, "pnl": 0.0}

        trades = float(len(subset))
        winrate = float(subset["is_win"].mean())
        pnl = float(subset["pnl"].sum())
        return {"trades": trades, "winrate": winrate, "pnl": pnl}

    def _profitability_state(self, segment: Dict[str, float]) -> Dict[str, Any]:
        sample_size = int(segment.get("trades", 0))
        winrate = float(segment.get("winrate", 0.0))

        state = {
            "sample_size": sample_size,
            "winrate": winrate,
            "penalty": 0.0,
            "hard_block": False,
            "state": "insufficient_data",
            "reason": "No hay suficiente evidencia estadistica para bloquear.",
        }

        if sample_size < 30:
            state["penalty"] = 0.02
            state["state"] = "low_sample"
            state["reason"] = "Muestra baja: solo penalizacion leve."
            return state

        if sample_size < 100:
            state["state"] = "medium_sample"
            if winrate < 0.48:
                state["penalty"] = 0.07
                state["reason"] = "Winrate segmentado bajo, penalizacion media."
            elif winrate < 0.52:
                state["penalty"] = 0.04
                state["reason"] = "Winrate neutro, penalizacion ligera."
            elif winrate >= 0.57:
                state["penalty"] = -0.03
                state["reason"] = "Segmento positivo, pequeño bono."
            return state

        state["state"] = "high_sample"
        if winrate < 0.38:
            state["penalty"] = 0.20
            state["hard_block"] = True
            state["reason"] = "Evidencia estadistica fuertemente negativa."
        elif winrate < 0.48:
            state["penalty"] = 0.14
            state["reason"] = "Segmento historicamente debil."
        elif winrate < 0.52:
            state["penalty"] = 0.06
            state["reason"] = "Segmento levemente negativo."
        elif winrate >= 0.58:
            state["penalty"] = -0.05
            state["reason"] = "Segmento fuerte con evidencia suficiente."
        return state

    def build(
        self,
        signal_payload: Dict[str, Any] | None,
        events_df: pd.DataFrame,
        provider_name: str | None = None,
    ) -> Dict[str, Any]:
        dashboard = self.analytics.compute(events_df)
        dash = dashboard.to_dict()
        selected_provider = (
            str((signal_payload or {}).get("provider") or provider_name or "").strip().lower()
        )
        provider_rankings = dash.get("provider_asset_rankings", {}) or {}
        top_assets_for_provider = provider_rankings.get(selected_provider, []) if selected_provider else []

        if top_assets_for_provider:
            if any(item.get("total_signals", 0) < 30 for item in top_assets_for_provider):
                best_assets_message = (
                    f"Top activos recomendados para {selected_provider}: ranking provisional (muestra baja en algunos activos)."
                )
            else:
                best_assets_message = f"Top activos recomendados para {selected_provider}."
        else:
            best_assets_message = (
                f"No hay suficiente historico para ranking de {selected_provider}."
                if selected_provider
                else "No hay proveedor activo para ranking."
            )

        if not signal_payload:
            return {
                "rentable_now": "NO",
                "reason": "no_active_signal",
                "recommendation": "Espera señal final para evaluar entrada.",
                "best_assets": self._values(dash["best_assets"], "symbol"),
                "best_hours": self._hour_ranges(dash["best_hours"]),
                "best_timeframes": self._values(dash["best_timeframes"], "interval"),
                "avoid_conditions": ["no_final_signal"],
                "profitability_filter_state": {"sample_size": 0, "penalty": 0.0, "hard_block": False},
                "provider": selected_provider or "unknown",
                "recommended_assets": top_assets_for_provider[:5],
                "best_assets_message": best_assets_message,
                "best_hours_message": "Sin señal activa: usar franjas con mejor winrate histórico.",
                "avoid_conditions_message": "Evita operar sin señal final congelada.",
                "performance_dashboard": dash,
            }

        df = self.analytics._prepare(events_df)
        generated_at = pd.to_datetime(int(signal_payload.get("generated_at_ms", 0)), unit="ms", utc=True)
        hour_utc = int(generated_at.hour)

        segment = self._segment_stats(
            df=df,
            symbol=str(signal_payload.get("symbol", "")),
            interval=str(signal_payload.get("interval", "")),
            hour_utc=hour_utc,
            volatility_regime=str(signal_payload.get("volatility_regime", "unknown")),
        )
        pf_state = self._profitability_state(segment)

        base_entry_score = float(signal_payload.get("entry_score", 0.0))
        entry_score_after_pf = max(0.0, min(1.0, base_entry_score - float(pf_state["penalty"])))

        blocked_by = list(signal_payload.get("blocked_by", []))
        if pf_state["hard_block"]:
            blocked_by.append("profitability_hard_block")
        elif float(pf_state["penalty"]) > 0.08:
            blocked_by.append("profitability_penalty_high")

        tradable_now = bool(
            signal_payload.get("directional_bias") in {"CALL", "PUT"}
            and not pf_state["hard_block"]
            and entry_score_after_pf >= self.min_entry_score
            and len(signal_payload.get("hard_blocks", [])) == 0
        )

        reason = "setup y rentabilidad segmentada alineados" if tradable_now else pf_state["reason"]
        recommendation = "ENTER_ON_NEXT_OPEN" if tradable_now else "WAIT"

        summary = (
            f"Sesgo {signal_payload.get('directional_bias', 'NEUTRAL')} con entry_score {entry_score_after_pf:.2f}. "
            f"{'Apto para entrada.' if tradable_now else 'Conviene esperar por menor ventaja estadistica.'}"
        )

        return {
            "rentable_now": "SI" if tradable_now else "NO",
            "reason": reason,
            "recommendation": recommendation,
            "summary_for_trader": summary,
            "entry_score_after_profitability": round(entry_score_after_pf, 4),
            "volatility_regime": signal_payload.get("volatility_regime", "unknown"),
            "market_regime": signal_payload.get("market_regime", "unknown"),
            "best_assets": self._values(dash["best_assets"], "symbol"),
            "best_hours": self._hour_ranges(dash["best_hours"]),
            "best_timeframes": self._values(dash["best_timeframes"], "interval"),
            "provider": selected_provider or "unknown",
            "recommended_assets": top_assets_for_provider[:5],
            "best_assets_message": best_assets_message,
            "avoid_conditions": sorted(set(blocked_by)),
            "best_hours_message": (
                f"Mejor franja reciente: {self._hour_ranges(dash['best_hours'])[:1][0]}"
                if dash.get("best_hours")
                else "Sin suficiente histórico por hora."
            ),
            "avoid_conditions_message": (
                "Evita operar cuando: " + ", ".join(sorted(set(blocked_by))[:4])
                if blocked_by
                else "Sin bloqueos relevantes detectados."
            ),
            "segment_stats": segment,
            "profitability_filter_state": pf_state,
            "performance_dashboard": dash,
        }
