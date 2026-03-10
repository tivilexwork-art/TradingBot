from __future__ import annotations

import queue
import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Deque, Dict, Optional

import pandas as pd

from core.candle_builder import CandleBuilder, LiveCandle
from core.historical_24h import analyze_last_24h
from core.incremental_features import IncrementalFeatureEngine
from core.latency import LatencyTracker
from core.prediction_engine import PredictionEngine
from core.recommendation_engine import RecommendationEngine
from core.storage import Storage
from core.time_sync import TimeSync
from providers.base_provider import MarketProvider, StreamKlineEvent


@dataclass
class _QueuedProviderEvent:
    event: StreamKlineEvent
    local_received_ms: int


class RealTimeEngine:
    def __init__(
        self,
        provider: MarketProvider,
        symbol: str,
        interval: str,
        history_limit: int = 800,
        storage: Optional[Storage] = None,
        enable_mtf_confirmation: bool = True,
        min_confidence: float = 0.50,
        min_entry_score: float = 0.55,
    ) -> None:
        self.provider = provider
        self.symbol = symbol
        self.interval = interval
        self.history_limit = history_limit
        self.min_confidence = min_confidence
        self.min_entry_score = min_entry_score
        self.enable_mtf_confirmation = enable_mtf_confirmation and provider.name != "iqoption"

        self.storage = storage or Storage()
        self.predictor = PredictionEngine(
            min_entry_score=min_entry_score,
            min_analysis_confidence=min_confidence,
        )
        self.recommender = RecommendationEngine(min_entry_score=min_entry_score)
        self.builder = CandleBuilder()
        self.time_sync = TimeSync(alpha=0.15)
        self.latency = LatencyTracker()
        self.incremental = IncrementalFeatureEngine(max_window=600)

        self._event_queue: queue.Queue[_QueuedProviderEvent] = queue.Queue(maxsize=3000)
        self._stop_event = threading.Event()
        self._worker_thread: Optional[threading.Thread] = None
        self._stream_thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()

        self._running = False
        self._provider_status = "idle"
        self._websocket_status = "disconnected"
        self._last_error: Optional[str] = None
        self._last_local_update_ms: Optional[int] = None

        self._history = pd.DataFrame(columns=["timestamp", "open", "high", "low", "close", "volume"])
        self._context_24h: Dict[str, Any] = {}
        self._active_candle_open_ms: Optional[int] = None
        self._mtf_cache_open_ms: Optional[int] = None
        self._mtf_cache_updated_ms: int = 0
        self._mtf_cache: Dict[str, str] = {}
        self._stages: Dict[str, Dict[str, Any]] = {}
        self._frozen_signal: Optional[Dict[str, Any]] = None
        self._last_published_signal: Optional[Dict[str, Any]] = None
        self._signal_history: Deque[Dict[str, Any]] = deque(maxlen=400)
        self._pending_outcomes: Dict[int, Dict[str, Any]] = {}
        self._incremental_metrics: Dict[str, float] = {}
        self._recommendation_view: Dict[str, Any] = {}
        self._performance_dashboard: Dict[str, Any] = {}

    @staticmethod
    def _interval_to_seconds(interval: str) -> int:
        raw = str(interval).strip().lower()
        if raw.endswith("m"):
            return int(raw[:-1]) * 60
        if raw.endswith("h"):
            return int(raw[:-1]) * 3600
        if raw.endswith("d"):
            return int(raw[:-1]) * 86400
        if raw.isdigit():
            return int(raw) * 60
        return 60

    @property
    def running(self) -> bool:
        return self._running

    def start(self) -> None:
        with self._lock:
            if self._running:
                return
            self._provider_status = "initializing"
            self._last_error = None

        history = self.provider.get_historical_klines(symbol=self.symbol, interval=self.interval, limit=self.history_limit)
        if history.empty:
            raise ValueError("No fue posible inicializar historico para tiempo real.")
        history = history.sort_values("timestamp").reset_index(drop=True)

        server_time_ms = self.provider.get_server_time_ms()
        self.time_sync.sync(exchange_time_ms=server_time_ms, local_time_ms=int(time.time() * 1000))

        with self._lock:
            self._history = history
            self.incremental = IncrementalFeatureEngine(max_window=600)
            self.incremental.seed_from_history(history)
            self._incremental_metrics = {}
            self._context_24h = self._build_context_24h(history)
            self._provider_status = "ready"
            self._websocket_status = "connecting"
            self._running = True
            self._stages = {}
            self._frozen_signal = None
            self._last_published_signal = None
            self._active_candle_open_ms = None
            self._mtf_cache_open_ms = None
            self._mtf_cache_updated_ms = 0
            self._mtf_cache = {}
            self._pending_outcomes = {}
            self._recommendation_view = {}
            self._performance_dashboard = {}
            self._stop_event.clear()
            while not self._event_queue.empty():
                try:
                    self._event_queue.get_nowait()
                except queue.Empty:
                    break
            self._refresh_recommendation_locked(None)

        self._stream_thread = threading.Thread(target=self._run_stream, daemon=True, name="stream-thread")
        self._worker_thread = threading.Thread(target=self._run_worker, daemon=True, name="engine-worker")
        self._stream_thread.start()
        self._worker_thread.start()

    def stop(self) -> None:
        with self._lock:
            if not self._running:
                return
            self._running = False
            self._provider_status = "stopping"
            self._websocket_status = "disconnecting"

        self._stop_event.set()
        if self._stream_thread is not None:
            self._stream_thread.join(timeout=3)
        if self._worker_thread is not None:
            self._worker_thread.join(timeout=3)

        with self._lock:
            self._provider_status = "stopped"
            self._websocket_status = "disconnected"

    def _run_stream(self) -> None:
        try:
            self.provider.stream_klines(
                symbol=self.symbol,
                interval=self.interval,
                on_event=self._on_provider_event,
                stop_event=self._stop_event,
                on_status=self._on_provider_status,
            )
        except Exception as exc:
            with self._lock:
                self._last_error = str(exc)
                self._websocket_status = "stream-failed"

    def _run_worker(self) -> None:
        last_server_sync_local_ms = 0
        last_reco_refresh_local_ms = 0

        while not self._stop_event.is_set():
            try:
                queued = self._event_queue.get(timeout=0.25)
                self._process_event(queued)
            except queue.Empty:
                pass

            with self._lock:
                self._evaluate_signal_stages_locked()

            now_local_ms = int(time.time() * 1000)
            if now_local_ms - last_server_sync_local_ms >= 30_000:
                last_server_sync_local_ms = now_local_ms
                try:
                    server_ms = self.provider.get_server_time_ms()
                    self.time_sync.sync(exchange_time_ms=server_ms, local_time_ms=now_local_ms)
                except Exception:
                    pass

            if now_local_ms - last_reco_refresh_local_ms >= 15_000:
                last_reco_refresh_local_ms = now_local_ms
                with self._lock:
                    self._refresh_recommendation_locked(self._stages.get("final"))

    def _on_provider_status(self, status: str) -> None:
        with self._lock:
            self._websocket_status = status

    def _on_provider_event(self, event: StreamKlineEvent) -> None:
        local_ms = int(time.time() * 1000)
        if self._event_queue.full():
            try:
                self._event_queue.get_nowait()
            except queue.Empty:
                pass
        self._event_queue.put(_QueuedProviderEvent(event=event, local_received_ms=local_ms))

    def _build_context_24h(self, frame: pd.DataFrame) -> Dict[str, Any]:
        interval_sec = self._interval_to_seconds(self.interval)
        candles_24h = max(20, int((24 * 3600) / max(interval_sec, 1)))
        return analyze_last_24h(frame.tail(candles_24h))

    def _append_closed_candle_locked(self, closed: LiveCandle) -> None:
        row_df = pd.DataFrame([closed.to_row()])
        self._history = pd.concat([self._history, row_df], ignore_index=True)
        self._history = self._history.drop_duplicates(subset=["timestamp"], keep="last")
        self._history = self._history.sort_values("timestamp").tail(self.history_limit).reset_index(drop=True)
        self._context_24h = self._build_context_24h(self._history)
        self._evaluate_pending_outcome_locked(closed)

    def _evaluate_pending_outcome_locked(self, closed_candle: LiveCandle) -> None:
        pending = self._pending_outcomes.pop(int(closed_candle.open_time_ms), None)
        if not pending:
            return

        prediction = str(pending.get("next_prediction", "NO TRADE"))
        outcome_label = "SKIP"
        is_win: Optional[int] = None
        pnl = 0.0

        if prediction in {"CALL", "PUT"}:
            bull = closed_candle.close > closed_candle.open
            bear = closed_candle.close < closed_candle.open
            if (prediction == "CALL" and bull) or (prediction == "PUT" and bear):
                outcome_label = "WIN"
                is_win = 1
                pnl = 1.0
            elif bull or bear:
                outcome_label = "LOSS"
                is_win = 0
                pnl = -1.0
            else:
                outcome_label = "DRAW"
                is_win = 0
                pnl = 0.0

        pending["outcome_label"] = outcome_label
        pending["is_win"] = is_win
        pending["pnl"] = pnl
        pending["target_candle_close_time_ms"] = int(closed_candle.close_time_ms)
        pending["evaluated_at_ms"] = int(time.time() * 1000)

        signal_event_id = pending.get("signal_event_id")
        if signal_event_id is not None:
            try:
                self.storage.mark_signal_outcome(
                    signal_event_id=int(signal_event_id),
                    target_candle_close_time_ms=int(closed_candle.close_time_ms),
                    outcome_label=outcome_label,
                    is_win=is_win,
                    pnl=pnl,
                    evaluated_at_ms=pending["evaluated_at_ms"],
                )
            except Exception:
                pass

        for row in self._signal_history:
            if row.get("signal_event_id") == signal_event_id:
                row.update(
                    {
                        "outcome_label": outcome_label,
                        "is_win": is_win,
                        "pnl": pnl,
                        "target_candle_close_time_ms": int(closed_candle.close_time_ms),
                        "evaluated_at_ms": pending["evaluated_at_ms"],
                    }
                )
                break

        self._refresh_recommendation_locked(self._stages.get("final"))

    def _roll_candle_cycle_locked(self, new_open_ms: int) -> None:
        if self._active_candle_open_ms is None:
            self._active_candle_open_ms = new_open_ms
            self._mtf_cache_open_ms = None
            self._mtf_cache_updated_ms = 0
            self._mtf_cache = {}
            self._stages = {}
            self._frozen_signal = None
            return

        if new_open_ms == self._active_candle_open_ms:
            return

        if self._frozen_signal is not None:
            published = dict(self._frozen_signal)
            published["published_at_open_time_ms"] = int(new_open_ms)
            published["target_candle_open_time_ms"] = int(new_open_ms)
            self._last_published_signal = published
            self._signal_history.appendleft(published)
            self._pending_outcomes[int(new_open_ms)] = published

        self._active_candle_open_ms = new_open_ms
        self._mtf_cache_open_ms = None
        self._mtf_cache_updated_ms = 0
        self._mtf_cache = {}
        self._stages = {}
        self._frozen_signal = None

    def _build_prediction_frame_locked(self) -> pd.DataFrame:
        if self.builder.current is None:
            return self._history.copy()
        row_df = pd.DataFrame([self.builder.current.to_row()])
        merged = pd.concat([self._history, row_df], ignore_index=True)
        merged = merged.drop_duplicates(subset=["timestamp"], keep="last")
        return merged.sort_values("timestamp").reset_index(drop=True)

    def _mtf_confirmation_locked(self) -> Dict[str, str]:
        if not self.enable_mtf_confirmation:
            return {}
        current = self.builder.current
        now_ms = int(time.time() * 1000)
        if (
            current is not None
            and self._mtf_cache_open_ms == current.open_time_ms
            and self._mtf_cache
            and (now_ms - self._mtf_cache_updated_ms) < 30_000
        ):
            return dict(self._mtf_cache)

        confirmations: Dict[str, str] = {}
        for tf in ("5m", "15m"):
            if tf == self.interval:
                continue
            try:
                frame = self.provider.get_historical_klines(self.symbol, tf, limit=250)
                ctx = analyze_last_24h(frame.tail(max(20, int((24 * 3600) / self._interval_to_seconds(tf)))))
                result = self.predictor.predict_next_candle(frame, ctx)
                confirmations[tf] = result.directional_bias
            except Exception:
                continue
        if current is not None:
            self._mtf_cache_open_ms = current.open_time_ms
            self._mtf_cache_updated_ms = now_ms
            self._mtf_cache = dict(confirmations)
        return confirmations

    def _refresh_recommendation_locked(self, signal_payload: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        try:
            events_df = self.storage.load_signal_events_df(limit=5000)
            reco = self.recommender.build(
                signal_payload=signal_payload,
                events_df=events_df,
                provider_name=self.provider.name,
            )
            self._recommendation_view = reco
            self._performance_dashboard = dict(reco.get("performance_dashboard", {}))
            return reco
        except Exception as exc:
            self._last_error = str(exc)
            return {}

    def _apply_mtf_adjustments(self, stage_payload: Dict[str, Any]) -> None:
        mtf = stage_payload.get("mtf_confirmation", {}) or {}
        bias = stage_payload.get("directional_bias")
        if bias not in {"CALL", "PUT"} or not mtf:
            return

        agreements = 0
        disagreements = 0
        for tf_bias in mtf.values():
            if tf_bias == bias:
                agreements += 1
            elif tf_bias in {"CALL", "PUT"}:
                disagreements += 1

        if agreements > disagreements:
            stage_payload["analysis_confidence"] = min(1.0, stage_payload["analysis_confidence"] + 0.03)
            stage_payload["entry_score"] = min(1.0, stage_payload["entry_score"] + 0.04)
        elif disagreements > agreements:
            stage_payload["analysis_confidence"] = max(0.0, stage_payload["analysis_confidence"] - 0.04)
            stage_payload["entry_score"] = max(0.0, stage_payload["entry_score"] - 0.06)
            stage_payload["blocked_by"].append("mtf_contradiction")

    def _merge_recommendation_into_stage(self, stage_payload: Dict[str, Any], recommendation: Dict[str, Any]) -> None:
        entry_after_pf = float(recommendation.get("entry_score_after_profitability", stage_payload["entry_score"]))
        pf_state = recommendation.get("profitability_filter_state", {})
        stage_payload["entry_score"] = max(0.0, min(1.0, entry_after_pf))
        stage_payload["confidence_score"] = round(float(stage_payload["analysis_confidence"]) * 100.0, 2)
        stage_payload["setup_quality_score"] = round(stage_payload["entry_score"] * 100.0, 2)
        stage_payload["signal_strength"] = (
            "strong"
            if stage_payload["analysis_confidence"] >= 0.78
            else ("medium" if stage_payload["analysis_confidence"] >= 0.62 else "weak")
        )
        stage_payload["setup_quality"] = (
            "strong"
            if stage_payload["setup_quality_score"] >= 78
            else ("moderate" if stage_payload["setup_quality_score"] >= 64 else "weak")
        )
        stage_payload["profitability_filter_state"] = pf_state
        stage_payload["sample_size"] = int(pf_state.get("sample_size", 0))

        if pf_state.get("hard_block"):
            stage_payload["hard_blocks"].append("profitability_hard_block")
        stage_payload["blocked_by"] = sorted(set(stage_payload["blocked_by"] + recommendation.get("avoid_conditions", [])))

        # Critical latency remains hard block.
        data_delay = float(stage_payload.get("latency", {}).get("data_delay_ms") or 0.0)
        if data_delay > 5000:
            stage_payload["hard_blocks"].append("critical_latency")
            stage_payload["blocked_by"].append("critical_latency")

        if abs(float(self.time_sync.offset_ms)) > 10_000:
            stage_payload["hard_blocks"].append("severe_time_sync_error")
            stage_payload["blocked_by"].append("severe_time_sync_error")

        tradable = bool(
            stage_payload["directional_bias"] in {"CALL", "PUT"}
            and stage_payload["analysis_confidence"] >= self.min_confidence
            and stage_payload["entry_score"] >= self.min_entry_score
            and len(stage_payload["hard_blocks"]) == 0
        )
        stage_payload["tradable_now"] = tradable
        stage_payload["next_prediction"] = stage_payload["directional_bias"] if tradable else "NO TRADE"

        if tradable:
            stage_payload["recommended_action"] = "ENTER_ON_NEXT_OPEN"
            stage_payload["summary_for_trader"] = (
                f"Sesgo {stage_payload['directional_bias']} claro y entrada aceptable (entry_score={stage_payload['entry_score']:.2f})."
            )
        else:
            stage_payload["recommended_action"] = "WAIT"
            blocked = ", ".join(stage_payload["blocked_by"][:3]) if stage_payload["blocked_by"] else "falta de ventaja"
            stage_payload["summary_for_trader"] = (
                f"Sesgo {stage_payload['directional_bias']} detectado, pero no conviene entrar ahora ({blocked})."
            )

    def _create_stage_signal_locked(self, stage: str, threshold_sec: int, now_exchange_ms: int) -> None:
        frame = self._build_prediction_frame_locked()
        prediction = self.predictor.predict_next_candle(frame, self._context_24h)
        current = self.builder.current
        if current is None:
            return

        generated_ms = int(time.time() * 1000)
        lead_ms = current.close_time_ms - now_exchange_ms
        self.latency.record_signal(
            signal_generated_time_ms=generated_ms,
            candle_close_time_ms=current.close_time_ms,
            exchange_now_ms=now_exchange_ms,
        )
        latency_summary = self.latency.summary()
        last_market = latency_summary.get("last_market", {}) or {}
        mtf = self._mtf_confirmation_locked()

        stage_payload = {
            "stage": stage,
            "provider": self.provider.name,
            "symbol": self.symbol,
            "interval": self.interval,
            "threshold_sec": threshold_sec,
            "generated_at_ms": generated_ms,
            "lead_time_before_close_ms": float(lead_ms),
            "candle_open_time_ms": int(current.open_time_ms),
            "candle_close_time_ms": int(current.close_time_ms),
            "directional_bias": prediction.directional_bias,
            "bias_strength": prediction.bias_strength,
            "why_bias": prediction.why_bias,
            "analysis_confidence": float(prediction.analysis_confidence),
            "entry_score": float(prediction.entry_score),
            "tradable_now": bool(prediction.tradable_now),
            "next_prediction": prediction.next_prediction,
            "blocked_by": list(prediction.blocked_by),
            "hard_blocks": list(prediction.hard_blocks),
            "confidence": float(prediction.analysis_confidence),  # legacy-compatible
            "confidence_score": float(prediction.confidence_score),
            "signal_strength": prediction.signal_strength,
            "market_quality": prediction.market_quality,
            "market_quality_score": float(prediction.market_quality_score),
            "setup_quality": prediction.setup_quality,
            "setup_quality_score": float(prediction.setup_quality_score),
            "volatility_regime": prediction.volatility_regime,
            "market_regime": prediction.market_regime,
            "reasons": prediction.reasons,
            "risks": prediction.risks,
            "risk_penalties": prediction.risk_penalties,
            "current_candle_bias": prediction.current_candle_bias,
            "call_probability": float(prediction.call_probability),
            "put_probability": float(prediction.put_probability),
            "body_size": prediction.body_size,
            "wick_ratio": prediction.wick_ratio,
            "close_position_in_range": prediction.close_position_in_range,
            "strong_close_flag": prediction.strong_close_flag,
            "exhaustion_flag": prediction.exhaustion_flag,
            "reversal_risk_flag": prediction.reversal_risk_flag,
            "bull_ratio_24h": float(self._context_24h.get("bull_ratio_24h", 0.0)),
            "volatility_24h": float(self._context_24h.get("volatility_24h", 0.0)),
            "context_24h": dict(self._context_24h),
            "mtf_confirmation": mtf,
            "latency": latency_summary,
            "exchange_time_ms": last_market.get("exchange_time_ms"),
            "local_time_ms": last_market.get("local_time_ms"),
            "tick_received_time_ms": last_market.get("tick_received_time_ms"),
            "processing_delay_ms": latency_summary.get("processing_delay_ms"),
            "websocket_delay_estimate_ms": latency_summary.get("websocket_delay_estimate_ms"),
            "threshold_used": prediction.threshold_used,
            "summary_for_trader": prediction.summary_for_trader,
            "recommended_action": prediction.recommended_action,
        }

        self._apply_mtf_adjustments(stage_payload)
        recommendation = self._refresh_recommendation_locked(stage_payload)
        stage_payload["recommendation"] = recommendation
        self._merge_recommendation_into_stage(stage_payload, recommendation)

        self._stages[stage] = stage_payload

        if stage == "final":
            self._frozen_signal = dict(stage_payload)
            try:
                signal_event_id = self.storage.save_signal_event(
                    {
                        "provider": self.provider.name,
                        "symbol": self.symbol,
                        "interval": self.interval,
                        "stage": stage_payload["stage"],
                        "candle_open_time_ms": stage_payload["candle_open_time_ms"],
                        "candle_close_time_ms": stage_payload["candle_close_time_ms"],
                        "signal_generated_time_ms": stage_payload["generated_at_ms"],
                        "next_prediction": stage_payload["next_prediction"],
                        "final_prediction": stage_payload["next_prediction"],
                        "directional_bias": stage_payload["directional_bias"],
                        "analysis_confidence": stage_payload["analysis_confidence"],
                        "entry_score": stage_payload["entry_score"],
                        "tradable_now": int(stage_payload["tradable_now"]),
                        "confidence": stage_payload["analysis_confidence"],
                        "confidence_score": stage_payload["confidence_score"],
                        "market_quality": stage_payload["market_quality_score"],
                        "setup_quality": stage_payload["setup_quality_score"],
                        "current_candle_bias": stage_payload["current_candle_bias"],
                        "market_regime": stage_payload["market_regime"],
                        "volatility_regime": stage_payload["volatility_regime"],
                        "momentum": float(self._incremental_metrics.get("momentum_inc", 0.0)),
                        "bull_ratio_24h": stage_payload["bull_ratio_24h"],
                        "volatility_24h": stage_payload["volatility_24h"],
                        "lead_time_before_close_ms": stage_payload["lead_time_before_close_ms"],
                        "data_delay_ms": stage_payload["latency"].get("data_delay_ms"),
                        "processing_delay_ms": stage_payload.get("processing_delay_ms"),
                        "websocket_delay_estimate_ms": stage_payload.get("websocket_delay_estimate_ms"),
                        "target_candle_open_time_ms": int(stage_payload["candle_close_time_ms"]) + 1,
                        "reasons": stage_payload["reasons"],
                        "raw_reasons": stage_payload["reasons"],
                        "risks": stage_payload["risks"],
                        "risk_penalties": stage_payload["risk_penalties"],
                        "blocked_by": stage_payload["blocked_by"],
                        "avoid_conditions": stage_payload["blocked_by"],
                        "recommendation": recommendation,
                        "latency": stage_payload["latency"],
                        "context": stage_payload["context_24h"],
                        "threshold_used": stage_payload["threshold_used"],
                        "profitability_filter_state": recommendation.get("profitability_filter_state", {}),
                        "sample_size": recommendation.get("profitability_filter_state", {}).get("sample_size", 0),
                        "summary_for_trader": stage_payload["summary_for_trader"],
                        "recommended_action": stage_payload["recommended_action"],
                    }
                )
                self._frozen_signal["signal_event_id"] = signal_event_id
                self._stages["final"]["signal_event_id"] = signal_event_id
            except Exception as exc:
                self._last_error = str(exc)

    def _evaluate_signal_stages_locked(self) -> None:
        current = self.builder.current
        if current is None:
            return

        if self._active_candle_open_ms != current.open_time_ms:
            self._roll_candle_cycle_locked(current.open_time_ms)

        exchange_now_ms = self.time_sync.exchange_now_ms()
        time_to_close_ms = current.close_time_ms - exchange_now_ms
        if time_to_close_ms <= -1500:
            return

        for stage_name, threshold_sec in [("pre", 15), ("confirm", 10), ("final", 5)]:
            if stage_name in self._stages:
                continue
            if time_to_close_ms <= threshold_sec * 1000:
                try:
                    self._create_stage_signal_locked(stage_name, threshold_sec, exchange_now_ms)
                except Exception as exc:
                    self._last_error = str(exc)

    def _process_event(self, queued: _QueuedProviderEvent) -> None:
        event = queued.event
        local_ms = queued.local_received_ms
        processed_local_ms = int(time.time() * 1000)
        with self._lock:
            if event.exchange_time_ms:
                self.time_sync.sync(exchange_time_ms=event.exchange_time_ms, local_time_ms=local_ms)
            self.latency.record_market_event(
                local_received_ms=local_ms,
                local_processed_ms=processed_local_ms,
                exchange_time_ms=event.exchange_time_ms,
                candle_open_time_ms=event.open_time_ms,
                candle_close_time_ms=event.close_time_ms,
            )

            closed_candle, opened_new = self.builder.ingest(event)
            if opened_new and self.builder.current is not None:
                self._roll_candle_cycle_locked(self.builder.current.open_time_ms)
            if closed_candle is not None:
                self._append_closed_candle_locked(closed_candle)

            self._last_local_update_ms = local_ms
            self._provider_status = "streaming"
            self._incremental_metrics = self.incremental.update_from_price(float(event.close))
            self._evaluate_signal_stages_locked()

    @staticmethod
    def _ms_to_iso(value: Optional[int]) -> Optional[str]:
        if value is None:
            return None
        return pd.to_datetime(value, unit="ms", utc=True).isoformat()

    def get_snapshot(self) -> Dict[str, Any]:
        with self._lock:
            current = self.builder.current
            exchange_now_ms = self.time_sync.exchange_now_ms()
            time_to_close_ms = None
            progress = None
            candle_open_iso = None
            candle_close_iso = None

            if current is not None:
                duration = max(1, current.close_time_ms - current.open_time_ms + 1)
                elapsed = exchange_now_ms - current.open_time_ms
                progress = max(0.0, min(1.0, elapsed / duration))
                time_to_close_ms = current.close_time_ms - exchange_now_ms
                candle_open_iso = self._ms_to_iso(current.open_time_ms)
                candle_close_iso = self._ms_to_iso(current.close_time_ms)

            snapshot = {
                "running": self._running,
                "provider": self.provider.name,
                "provider_status": self._provider_status,
                "websocket_status": self._websocket_status,
                "symbol": self.symbol,
                "interval": self.interval,
                "candle_open_time": candle_open_iso,
                "candle_close_time": candle_close_iso,
                "time_to_close_sec": (time_to_close_ms / 1000.0) if time_to_close_ms is not None else None,
                "candle_progress": progress,
                "current_candle": current.to_row() if current is not None else None,
                "pre_signal": self._stages.get("pre"),
                "confirm_signal": self._stages.get("confirm"),
                "final_signal": self._stages.get("final"),
                "frozen_signal": self._frozen_signal,
                "last_published_signal": self._last_published_signal,
                "signal_history": list(self._signal_history),
                "context_24h": dict(self._context_24h),
                "latency": self.latency.summary(),
                "clock_offset_ms": self.time_sync.offset_ms,
                "incremental_features": dict(self._incremental_metrics),
                "recommendation_view": dict(self._recommendation_view),
                "performance_dashboard": dict(self._performance_dashboard),
                "last_local_update_ms": self._last_local_update_ms,
                "last_error": self._last_error,
            }
            return snapshot
