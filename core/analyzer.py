from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List


@dataclass
class AnalysisResult:
    signal: str
    confidence: float
    call_probability: float
    put_probability: float
    market_regime: str
    reasons: List[str]
    risks: List[str]
    latest: Dict[str, float]


class MarketAnalyzer:
    def analyze(self, latest: Dict[str, float]) -> AnalysisResult:
        bull = 0.0
        bear = 0.0
        reasons: List[str] = []
        risks: List[str] = []

        price = latest["close"]
        ema9 = latest["ema9"]
        ema21 = latest["ema21"]
        ema50 = latest["ema50"]
        rsi = latest["rsi14"]
        macd_hist = latest["macd_hist"]
        vol_ratio = latest["volume_ratio"]
        slope5 = latest["trend_slope_5"]

        # 24h historical behavior influence
        bull_ratio_24h = latest.get("bull_ratio_24h",0.5)
        volatility_24h = latest.get("volatility_24h",0)

        if bull_ratio_24h > 0.55:
            bull += 0.5
            reasons.append("24h bullish bias")
        if bull_ratio_24h < 0.45:
            bear += 0.5
            reasons.append("24h bearish bias")

        if volatility_24h > 0.003:
            reasons.append("High volatility regime (24h)")

        slope10 = latest["trend_slope_10"]
        atr_pct = latest["atr_pct"]
        body_ratio = latest["body_ratio"]
        lower_wick = latest["lower_wick"]
        upper_wick = latest["upper_wick"]
        candle_range = max(latest["range"], 1e-9)
        dist_upper = latest["dist_to_bb_upper"]
        dist_lower = latest["dist_to_bb_lower"]

        if price > ema9 > ema21:
            bull += 2.0
            reasons.append("precio por encima de EMA9 y EMA21")
        elif price < ema9 < ema21:
            bear += 2.0
            reasons.append("precio por debajo de EMA9 y EMA21")

        if ema21 > ema50:
            bull += 1.2
        elif ema21 < ema50:
            bear += 1.2

        if 52 <= rsi <= 68:
            bull += 1.2
            reasons.append("RSI en zona de impulso alcista")
        elif 32 <= rsi <= 48:
            bear += 1.2
            reasons.append("RSI en zona de impulso bajista")
        elif rsi > 74:
            risks.append("RSI alto: posible agotamiento alcista")
            bear += 0.6
        elif rsi < 26:
            risks.append("RSI bajo: posible rebote técnico")
            bull += 0.6

        if macd_hist > 0:
            bull += 1.0
            reasons.append("MACD histograma positivo")
        elif macd_hist < 0:
            bear += 1.0
            reasons.append("MACD histograma negativo")

        if slope5 > 0 and slope10 > 0:
            bull += 1.5
            reasons.append("pendiente corta y media positivas")
        elif slope5 < 0 and slope10 < 0:
            bear += 1.5
            reasons.append("pendiente corta y media negativas")

        if vol_ratio > 1.2:
            reasons.append("volumen superior al promedio reciente")
            if bull > bear:
                bull += 0.8
            elif bear > bull:
                bear += 0.8
        elif vol_ratio < 0.8:
            risks.append("volumen débil: confirmación limitada")

        if lower_wick / candle_range > 0.45 and latest["close"] >= latest["open"]:
            bull += 0.9
            reasons.append("rechazo inferior en la vela reciente")
        if upper_wick / candle_range > 0.45 and latest["close"] <= latest["open"]:
            bear += 0.9
            reasons.append("rechazo superior en la vela reciente")

        if dist_upper < 0.002:
            risks.append("precio cerca de banda superior")
            bear += 0.4
        if dist_lower < 0.002:
            risks.append("precio cerca de banda inferior")
            bull += 0.4

        if atr_pct > 0.012:
            market_regime = "alta volatilidad"
            risks.append("volatilidad elevada")
        elif atr_pct < 0.003:
            market_regime = "compresión / rango"
            risks.append("mercado comprimido")
        elif abs(slope10) > 0:
            market_regime = "tendencial"
        else:
            market_regime = "mixto"

        if body_ratio < 0.2:
            risks.append("vela de cuerpo pequeño: indecisión")

        total = bull + bear + 1e-9
        call_prob = bull / total
        put_prob = bear / total
        confidence = abs(call_prob - put_prob)

        if confidence < 0.12:
            signal = "NO TRADE"
        else:
            signal = "CALL" if call_prob > put_prob else "PUT"

        if market_regime == "alta volatilidad" and confidence < 0.2:
            signal = "NO TRADE"

        return AnalysisResult(
            signal=signal,
            confidence=round(confidence, 4),
            call_probability=round(call_prob, 4),
            put_probability=round(put_prob, 4),
            market_regime=market_regime,
            reasons=reasons[:6],
            risks=risks[:6],
            latest=latest,
        )
