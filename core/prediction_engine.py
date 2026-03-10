from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Dict, List

import pandas as pd

from core.analyzer import MarketAnalyzer
from core.features import build_features


@dataclass
class RiskPenalty:
    risk_name: str
    penalty: float
    impact: str
    description: str

    def to_dict(self) -> Dict:
        return asdict(self)


@dataclass
class PredictionResult:
    directional_bias: str
    bias_strength: str
    why_bias: List[str]
    analysis_confidence: float
    entry_score: float
    tradable_now: bool
    next_prediction: str
    blocked_by: List[str]
    confidence_score: float
    signal_strength: str
    market_quality: str
    market_quality_score: float
    setup_quality: str
    setup_quality_score: float
    volatility_regime: str
    market_regime: str
    current_candle_bias: str
    call_probability: float
    put_probability: float
    reasons: List[str]
    risks: List[str]
    risk_penalties: List[Dict]
    hard_blocks: List[str]
    body_size: float
    wick_ratio: float
    close_position_in_range: float
    strong_close_flag: bool
    exhaustion_flag: bool
    reversal_risk_flag: bool
    summary_for_trader: str
    recommended_action: str
    threshold_used: Dict[str, float]
    latest: Dict[str, float]

    def to_dict(self) -> Dict:
        return asdict(self)


def _quality_label(score: float) -> str:
    if score >= 82:
        return "excellent"
    if score >= 70:
        return "good"
    if score >= 58:
        return "fair"
    return "poor"


def _setup_label(score: float) -> str:
    if score >= 78:
        return "strong"
    if score >= 64:
        return "moderate"
    return "weak"


def _strength_label(score: float) -> str:
    if score >= 0.78:
        return "strong"
    if score >= 0.62:
        return "medium"
    return "weak"


class PredictionEngine:
    def __init__(self, min_entry_score: float = 0.55, min_analysis_confidence: float = 0.50) -> None:
        self.analyzer = MarketAnalyzer()
        self.min_entry_score = min_entry_score
        self.min_analysis_confidence = min_analysis_confidence

    @staticmethod
    def _clip01(value: float) -> float:
        return max(0.0, min(1.0, value))

    def _candle_close_features(self, frame: pd.DataFrame) -> Dict[str, float | bool]:
        row = frame.iloc[-1]
        high = float(row["high"])
        low = float(row["low"])
        open_ = float(row["open"])
        close = float(row["close"])

        candle_range = max(high - low, 1e-9)
        body = abs(close - open_)
        upper_wick = max(0.0, high - max(open_, close))
        lower_wick = max(0.0, min(open_, close) - low)
        wick_ratio = (upper_wick + lower_wick) / candle_range
        close_pos = (close - low) / candle_range
        body_ratio = body / candle_range

        strong_close_flag = (close >= open_ and close_pos >= 0.80) or (close < open_ and close_pos <= 0.20)
        exhaustion_flag = body_ratio < 0.22 and wick_ratio > 0.72
        reversal_risk_flag = (
            (close >= open_ and upper_wick / candle_range > 0.50)
            or (close < open_ and lower_wick / candle_range > 0.50)
            or exhaustion_flag
        )

        return {
            "body_size": float(body),
            "wick_ratio": float(wick_ratio),
            "close_position_in_range": float(close_pos),
            "strong_close_flag": bool(strong_close_flag),
            "exhaustion_flag": bool(exhaustion_flag),
            "reversal_risk_flag": bool(reversal_risk_flag),
        }

    def _risk_penalties(
        self,
        latest: Dict[str, float],
        ctx: Dict,
        market_regime: str,
        volatility_regime: str,
        candle_eval: Dict[str, float | bool],
        directional_bias: str,
    ) -> List[RiskPenalty]:
        penalties: List[RiskPenalty] = []

        volume_ratio = float(latest.get("volume_ratio", 1.0))
        if volume_ratio < 0.85:
            penalties.append(
                RiskPenalty("weak_volume", 0.08, "medium", "Volumen bajo respecto al promedio reciente")
            )

        if str(market_regime) == "choppy":
            penalties.append(
                RiskPenalty("choppy_market", 0.12, "high", "Mercado erratico con riesgo de falsas rupturas")
            )
        elif str(market_regime) == "lateral":
            penalties.append(
                RiskPenalty("lateral_market", 0.10, "medium", "Mercado lateral con direccion inconsistente")
            )
        elif str(market_regime) == "slow":
            penalties.append(
                RiskPenalty("slow_market", 0.08, "medium", "Mercado lento con baja expansion de velas")
            )

        if volatility_regime == "low":
            penalties.append(
                RiskPenalty("low_volatility", 0.10, "medium", "Volatilidad baja limita continuidad de precio")
            )

        if bool(candle_eval["reversal_risk_flag"]):
            penalties.append(
                RiskPenalty("reversal_risk", 0.12, "high", "Cierre y mechas sugieren posible reversion")
            )
        if bool(candle_eval["exhaustion_flag"]):
            penalties.append(
                RiskPenalty("exhaustion_risk", 0.10, "medium", "Vela con agotamiento/indecision")
            )

        dist_upper = float(latest.get("dist_to_bb_upper", 0.01))
        dist_lower = float(latest.get("dist_to_bb_lower", 0.01))
        if directional_bias == "CALL" and dist_upper < 0.002:
            penalties.append(
                RiskPenalty("near_resistance", 0.06, "low", "Precio muy cercano a zona de techo/banda superior")
            )
        if directional_bias == "PUT" and dist_lower < 0.002:
            penalties.append(
                RiskPenalty("near_support", 0.06, "low", "Precio muy cercano a zona de soporte/banda inferior")
            )

        if str(ctx.get("market_regime_24h", "")) in {"choppy", "lateral"}:
            penalties.append(
                RiskPenalty("choppy_or_lateral_24h", 0.07, "medium", "Contexto 24h con ruido o rango")
            )

        rsi = float(latest.get("rsi14", 50.0))
        if directional_bias == "CALL" and rsi > 78:
            penalties.append(RiskPenalty("overextended_up", 0.07, "medium", "RSI sobreextendido al alza"))
        if directional_bias == "PUT" and rsi < 22:
            penalties.append(RiskPenalty("overextended_down", 0.07, "medium", "RSI sobreextendido a la baja"))

        return penalties

    def predict_next_candle(self, frame: pd.DataFrame, context_24h: Dict | None = None) -> PredictionResult:
        if len(frame) < 30:
            raise ValueError("Se requieren al menos 30 velas para una prediccion robusta.")

        ctx = context_24h or {}
        bundle = build_features(frame)
        latest = dict(bundle.latest)
        latest["bull_ratio_24h"] = float(ctx.get("bull_ratio_24h", 0.5))
        latest["volatility_24h"] = float(ctx.get("volatility_24h", 0.0))

        analysis = self.analyzer.analyze(latest)
        candle_eval = self._candle_close_features(frame)
        call_prob = float(analysis.call_probability)
        put_prob = float(analysis.put_probability)

        prob_gap = abs(call_prob - put_prob)
        directional_bias = "NEUTRAL"
        if prob_gap >= 0.07:
            directional_bias = "CALL" if call_prob > put_prob else "PUT"

        current_candle_bias = "neutral"
        if latest.get("close", 0.0) > latest.get("open", 0.0):
            current_candle_bias = "bull"
        elif latest.get("close", 0.0) < latest.get("open", 0.0):
            current_candle_bias = "bear"

        # Analysis confidence means "claridad direccional", not "permiso de entrada".
        analysis_conf = float(analysis.confidence)
        if directional_bias != "NEUTRAL":
            analysis_conf += 0.04
        if bool(candle_eval["strong_close_flag"]):
            analysis_conf += 0.04
        if directional_bias == "CALL" and current_candle_bias == "bull":
            analysis_conf += 0.02
        if directional_bias == "PUT" and current_candle_bias == "bear":
            analysis_conf += 0.02
        if directional_bias == "CALL" and current_candle_bias == "bear":
            analysis_conf -= 0.03
        if directional_bias == "PUT" and current_candle_bias == "bull":
            analysis_conf -= 0.03
        analysis_conf = self._clip01(analysis_conf)

        market_regime = str(ctx.get("market_regime_24h") or analysis.market_regime or "neutral")
        volatility_regime = str(ctx.get("volatility_regime") or "medium")
        penalties = self._risk_penalties(
            latest=latest,
            ctx=ctx,
            market_regime=market_regime,
            volatility_regime=volatility_regime,
            candle_eval=candle_eval,
            directional_bias=directional_bias,
        )
        total_penalty = sum(p.penalty for p in penalties)

        # Entry score starts from analysis confidence and applies penalties/bonuses.
        entry_score = analysis_conf - total_penalty
        if bool(candle_eval["strong_close_flag"]):
            entry_score += 0.03
        entry_score = self._clip01(entry_score)

        hard_blocks: List[str] = []
        if directional_bias == "NEUTRAL":
            hard_blocks.append("directional_indecision")
        if analysis_conf < self.min_analysis_confidence:
            hard_blocks.append("analysis_confidence_too_low")

        blocked_by: List[str] = []
        if hard_blocks:
            blocked_by.extend(hard_blocks)
        if entry_score < self.min_entry_score:
            sorted_penalties = sorted(penalties, key=lambda x: x.penalty, reverse=True)
            blocked_by.extend([p.risk_name for p in sorted_penalties[:3]])
            blocked_by.append("entry_score_below_threshold")

        tradable_now = bool(directional_bias != "NEUTRAL" and not hard_blocks and entry_score >= self.min_entry_score)
        next_prediction = directional_bias if tradable_now else "NO TRADE"

        reasons = list(analysis.reasons)
        risks = list(analysis.risks)
        why_bias = reasons[:4]
        if directional_bias == "NEUTRAL":
            why_bias = ["direccion sin ventaja clara entre CALL y PUT"]

        if bool(candle_eval["strong_close_flag"]):
            reasons.append("strong candle close")
        if bool(candle_eval["exhaustion_flag"]):
            risks.append("exhaustion pattern")
        if bool(candle_eval["reversal_risk_flag"]):
            risks.append("reversal risk")

        confidence_score = analysis_conf * 100.0
        market_quality_score = max(0.0, min(100.0, confidence_score - (total_penalty * 25.0)))
        setup_quality_score = max(0.0, min(100.0, entry_score * 100.0))

        if tradable_now:
            summary = f"Sesgo {directional_bias} con entrada aceptable según score."
            action = "ENTER_ON_NEXT_OPEN"
        else:
            if directional_bias == "NEUTRAL":
                summary = "Mercado sin sesgo claro. Mejor esperar."
            else:
                summary = f"Sesgo {directional_bias} detectado, pero la entrada no alcanza el umbral."
            action = "WAIT"

        return PredictionResult(
            directional_bias=directional_bias,
            bias_strength=_strength_label(analysis_conf),
            why_bias=why_bias[:6],
            analysis_confidence=round(analysis_conf, 4),
            entry_score=round(entry_score, 4),
            tradable_now=tradable_now,
            next_prediction=next_prediction,
            blocked_by=sorted(set(blocked_by))[:8],
            confidence_score=round(confidence_score, 2),
            signal_strength=_strength_label(analysis_conf),
            market_quality=_quality_label(market_quality_score),
            market_quality_score=round(market_quality_score, 2),
            setup_quality=_setup_label(setup_quality_score),
            setup_quality_score=round(setup_quality_score, 2),
            volatility_regime=volatility_regime,
            market_regime=market_regime,
            current_candle_bias=current_candle_bias,
            call_probability=round(call_prob, 4),
            put_probability=round(put_prob, 4),
            reasons=reasons[:10],
            risks=risks[:10],
            risk_penalties=[p.to_dict() for p in penalties],
            hard_blocks=hard_blocks[:6],
            body_size=round(float(candle_eval["body_size"]), 8),
            wick_ratio=round(float(candle_eval["wick_ratio"]), 6),
            close_position_in_range=round(float(candle_eval["close_position_in_range"]), 6),
            strong_close_flag=bool(candle_eval["strong_close_flag"]),
            exhaustion_flag=bool(candle_eval["exhaustion_flag"]),
            reversal_risk_flag=bool(candle_eval["reversal_risk_flag"]),
            summary_for_trader=summary,
            recommended_action=action,
            threshold_used={
                "min_entry_score": self.min_entry_score,
                "min_analysis_confidence": self.min_analysis_confidence,
            },
            latest=latest,
        )
