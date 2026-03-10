from __future__ import annotations

import json
import os
from pathlib import Path
import sys
import time
from typing import Any, Dict, Optional

import pandas as pd
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from core.config import load_config
from core.realtime_engine import RealTimeEngine
from core.storage import Storage
from providers.provider_router import get_provider


st.set_page_config(page_title="Binary Bot V6 - Profitability Analyzer", layout="wide")
st.title("Binary Options Analyzer V6")
st.caption("Prediccion anticipada de siguiente vela + filtro NO TRADE + recomendador de rentabilidad.")


def _init_state() -> None:
    if "rt_engine" not in st.session_state:
        st.session_state.rt_engine = None
    if "rt_engine_key" not in st.session_state:
        st.session_state.rt_engine_key = None
    if "symbols_cache" not in st.session_state:
        st.session_state.symbols_cache = {}


def _stop_engine() -> None:
    engine: Optional[RealTimeEngine] = st.session_state.get("rt_engine")
    if engine is not None:
        try:
            engine.stop()
        except Exception:
            pass
    st.session_state.rt_engine = None
    st.session_state.rt_engine_key = None


def _signal_summary(signal_payload: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    if not signal_payload:
        return {}
    return {
        "stage": signal_payload.get("stage"),
        "directional_bias": signal_payload.get("directional_bias"),
        "bias_strength": signal_payload.get("bias_strength"),
        "analysis_confidence": signal_payload.get("analysis_confidence"),
        "entry_score": signal_payload.get("entry_score"),
        "tradable_now": signal_payload.get("tradable_now"),
        "next_prediction": signal_payload.get("next_prediction"),
        "confidence_score": signal_payload.get("confidence_score"),
        "signal_strength": signal_payload.get("signal_strength"),
        "market_quality": signal_payload.get("market_quality"),
        "market_quality_score": signal_payload.get("market_quality_score"),
        "setup_quality": signal_payload.get("setup_quality"),
        "setup_quality_score": signal_payload.get("setup_quality_score"),
        "volatility_regime": signal_payload.get("volatility_regime"),
        "market_regime": signal_payload.get("market_regime"),
        "lead_time_before_close_ms": signal_payload.get("lead_time_before_close_ms"),
        "blocked_by": signal_payload.get("blocked_by"),
        "risk_penalties": signal_payload.get("risk_penalties"),
        "summary_for_trader": signal_payload.get("summary_for_trader"),
        "recommended_action": signal_payload.get("recommended_action"),
        "reasons": signal_payload.get("reasons"),
        "risks": signal_payload.get("risks"),
        "why_bias": signal_payload.get("why_bias"),
        "threshold_used": signal_payload.get("threshold_used"),
        "profitability_filter_state": signal_payload.get("profitability_filter_state"),
        "mtf_confirmation": signal_payload.get("mtf_confirmation", {}),
    }


def _safe_dataframe(rows: list[dict]) -> pd.DataFrame:
    df = pd.DataFrame(rows)
    if df.empty:
        return df

    for col in df.columns:
        if df[col].dtype != "object":
            continue
        if df[col].map(lambda v: isinstance(v, (dict, list, tuple, set))).any():
            df[col] = df[col].map(
                lambda v: json.dumps(v, ensure_ascii=False, default=str)
                if isinstance(v, (dict, list, tuple, set))
                else v
            )
    return df


def _render_recommendation_panel(reco: Dict[str, Any]) -> None:
    rentable = reco.get("rentable_now", "NO")
    reason = reco.get("reason", "n/a")
    entry_score_pf = float(reco.get("entry_score_after_profitability", 0.0))

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("RENTABLE AHORA", rentable)
    col2.metric("Entry Score (post PF)", f"{entry_score_pf:.3f}")
    col3.metric("Filter State", str(reco.get("profitability_filter_state", {}).get("state", "n/a")))
    col4.metric("Sample Size", int(reco.get("profitability_filter_state", {}).get("sample_size", 0)))

    st.info(f"Motivo: {reason}")
    st.write(f"Recomendacion: {reco.get('recommendation', 'n/a')}")
    st.write(f"Resumen: {reco.get('summary_for_trader', 'n/a')}")
    if reco.get("best_assets_message"):
        st.info(str(reco.get("best_assets_message")))
    if reco.get("best_hours_message"):
        st.write(f"Best hours: {reco.get('best_hours_message')}")
    if reco.get("avoid_conditions_message"):
        st.write(f"Avoid conditions: {reco.get('avoid_conditions_message')}")

    grid1, grid2 = st.columns(2)
    with grid1:
        st.json(
            {
                "best_assets": reco.get("best_assets", []),
                "best_timeframes": reco.get("best_timeframes", []),
                "best_hours_utc": reco.get("best_hours", []),
            }
        )
    with grid2:
        st.json(
            {
                "volatility_regime": reco.get("volatility_regime"),
                "market_regime": reco.get("market_regime"),
                "avoid_conditions": reco.get("avoid_conditions", []),
                "segment_stats": reco.get("segment_stats", {}),
                "profitability_filter_state": reco.get("profitability_filter_state", {}),
            }
        )

    recommended_assets = reco.get("recommended_assets", [])
    if recommended_assets:
        provider_label = str(reco.get("provider", "provider")).upper()
        st.markdown(f"**Top activos recomendados actualmente para {provider_label}**")
        st.dataframe(_safe_dataframe(recommended_assets), width="stretch")


def _render_performance_dashboard(perf: Dict[str, Any]) -> None:
    if not perf:
        return
    overall = perf.get("overall", {})
    if not overall:
        return

    st.subheader("Rendimiento Historico")
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total Trades", overall.get("total_trades", 0))
    c2.metric("Winrate", f"{overall.get('winrate', 0.0):.2%}")
    c3.metric("Expected Value", f"{overall.get('expected_value', 0.0):.4f}")
    c4.metric("Profit Factor", f"{overall.get('profit_factor', 0.0):.3f}")

    c5, c6, c7 = st.columns(3)
    c5.metric("Max Win Streak", overall.get("max_winning_streak", 0))
    c6.metric("Max Loss Streak", overall.get("max_losing_streak", 0))
    c7.metric("Approx Drawdown", f"{overall.get('approx_drawdown', 0.0):.4f}")

    for title, key in [
        ("By Asset", "by_asset"),
        ("By Provider", "by_provider"),
        ("By Hour UTC", "by_hour"),
        ("By Timeframe", "by_timeframe"),
        ("By Volatility Regime", "by_volatility"),
        ("By Market Regime", "by_market_regime"),
        ("By Confidence Bucket", "by_confidence"),
        ("By Signal Type", "by_signal_type"),
    ]:
        rows = perf.get(key, [])
        if rows:
            st.markdown(f"**{title}**")
            st.dataframe(_safe_dataframe(rows), width="stretch")

    provider_rankings = perf.get("provider_asset_rankings", {})
    if provider_rankings:
        st.markdown("**Provider Asset Rankings**")
        for provider_name, rows in provider_rankings.items():
            st.markdown(f"`{provider_name}`")
            if rows:
                st.dataframe(_safe_dataframe(rows), width="stretch")
            else:
                st.caption("Sin historico suficiente.")


def _render_snapshot(snapshot: Dict[str, Any]) -> None:
    top_1, top_2, top_3, top_4 = st.columns(4)
    top_1.metric("Provider Status", snapshot.get("provider_status", "n/a"))
    top_2.metric("WebSocket", snapshot.get("websocket_status", "n/a"))
    ttc = snapshot.get("time_to_close_sec")
    top_3.metric("Time To Close (s)", f"{ttc:.2f}" if isinstance(ttc, (int, float)) else "n/a")
    top_4.metric("Clock Offset (ms)", f"{snapshot.get('clock_offset_ms', 0):.1f}")

    if snapshot.get("candle_progress") is not None:
        st.progress(max(0.0, min(1.0, float(snapshot["candle_progress"]))))

    left, right = st.columns(2)
    with left:
        st.subheader("Current Candle")
        st.json(
            {
                "open_time": snapshot.get("candle_open_time"),
                "close_time": snapshot.get("candle_close_time"),
                "ohlcv": snapshot.get("current_candle"),
                "incremental_features": snapshot.get("incremental_features", {}),
            }
        )
    with right:
        st.subheader("Signals (Next Candle)")
        st.json(
            {
                "pre_15s": _signal_summary(snapshot.get("pre_signal")),
                "confirm_10s": _signal_summary(snapshot.get("confirm_signal")),
                "final_5s": _signal_summary(snapshot.get("final_signal")),
                "frozen_signal": _signal_summary(snapshot.get("frozen_signal")),
                "last_published_signal": _signal_summary(snapshot.get("last_published_signal")),
            }
        )

    st.subheader("Contexto 24h")
    st.json(snapshot.get("context_24h", {}))

    st.subheader("Latency")
    st.json(snapshot.get("latency", {}))

    recommendation = snapshot.get("recommendation_view", {})
    if recommendation:
        st.subheader("Recommendation Engine")
        _render_recommendation_panel(recommendation)

    performance = snapshot.get("performance_dashboard", {})
    if performance:
        _render_performance_dashboard(performance)

    history = snapshot.get("signal_history", [])
    if history:
        st.subheader("Signal Log (incluye resultado)")
        st.dataframe(_safe_dataframe(history), width="stretch")

    if snapshot.get("last_error"):
        st.error(f"Engine error: {snapshot['last_error']}")


def _load_backend_snapshot(state_file: Path) -> Dict[str, Any]:
    if not state_file.exists():
        return {}
    try:
        return json.loads(state_file.read_text(encoding="utf-8"))
    except Exception:
        return {}


def main() -> None:
    _init_state()
    config = load_config(PROJECT_ROOT / "config.toml")

    provider_options = ["bybit", "binance", "iqoption"]
    default_provider_idx = provider_options.index(config.provider_default) if config.provider_default in provider_options else 0

    sidebar = st.sidebar
    sidebar.header("Settings")
    default_external_backend = str(os.getenv("UI_EXTERNAL_BACKEND", "false")).strip().lower() in {"1", "true", "yes"}
    use_external_backend = bool(sidebar.checkbox("Use external backend state", value=default_external_backend))
    state_file_path = Path(sidebar.text_input("Backend state file", "data/runtime_state.json"))

    provider_name = sidebar.selectbox("API Provider", provider_options, index=default_provider_idx)
    refresh_symbols = bool(sidebar.button("Refresh Symbols"))
    refresh_seconds = int(sidebar.number_input("UI refresh (sec)", min_value=1, max_value=10, value=1, step=1))

    if use_external_backend:
        snapshot = _load_backend_snapshot(state_file_path)
        if not snapshot:
            st.warning(
                f"No se encontro estado backend en `{state_file_path}`. "
                "Levanta `app/backend_service.py` o desactiva este modo."
            )
            return
        st.success("Modo solo visualizacion activo (backend desacoplado).")
        _render_snapshot(snapshot)
        time.sleep(refresh_seconds)
        st.rerun()
        return

    symbols = st.session_state.symbols_cache.get(provider_name)
    if refresh_symbols or not symbols:
        provider_for_symbols = get_provider(provider_name, config=config)
        try:
            symbols = provider_for_symbols.get_symbols()
            st.session_state.symbols_cache[provider_name] = symbols
        except Exception as exc:
            if symbols:
                st.warning(f"No se pudo refrescar activos de {provider_name}: {exc}. Usando cache local.")
            else:
                st.error(f"No se pudo cargar activos para {provider_name}: {exc}")
                st.stop()

    if not symbols:
        st.warning(f"{provider_name} no devolvio activos disponibles.")
        st.stop()

    symbol = sidebar.selectbox("Asset", symbols, index=0)
    interval = sidebar.selectbox("Timeframe", ["1m", "3m", "5m", "15m", "30m"], index=0)
    min_confidence = float(sidebar.slider("Min Analysis Confidence", min_value=0.40, max_value=0.90, value=0.50, step=0.01))
    min_entry_score = float(sidebar.slider("Min Entry Score", min_value=0.40, max_value=0.90, value=0.55, step=0.01))
    enable_mtf = bool(sidebar.checkbox("Enable MTF confirmation (5m/15m)", value=True))

    run_col, stop_col = st.columns(2)
    selected_key = f"{provider_name}|{symbol}|{interval}|{min_confidence:.2f}|{min_entry_score:.2f}|{int(enable_mtf)}"

    with run_col:
        if st.button("Start Realtime Analysis"):
            current_engine: Optional[RealTimeEngine] = st.session_state.get("rt_engine")
            if current_engine is not None and st.session_state.get("rt_engine_key") != selected_key:
                _stop_engine()

            if st.session_state.get("rt_engine") is None:
                try:
                    provider = get_provider(provider_name, config=config)
                    engine = RealTimeEngine(
                        provider=provider,
                        symbol=symbol,
                        interval=interval,
                        storage=Storage(),
                        enable_mtf_confirmation=enable_mtf,
                        min_confidence=min_confidence,
                        min_entry_score=min_entry_score,
                    )
                    engine.start()
                    st.session_state.rt_engine = engine
                    st.session_state.rt_engine_key = selected_key
                    st.success("Engine started.")
                except Exception as exc:
                    st.error(f"No se pudo iniciar engine realtime: {exc}")

    with stop_col:
        if st.button("Stop Realtime Analysis"):
            _stop_engine()
            st.info("Engine detenido.")

    engine = st.session_state.get("rt_engine")
    engine_key = st.session_state.get("rt_engine_key")
    if engine is None:
        st.info("Motor detenido. Inicia el analisis en tiempo real desde el boton superior.")
        return

    if engine_key != selected_key:
        st.warning("La seleccion actual no coincide con el engine activo. Reinicia para aplicar los cambios.")

    snapshot = engine.get_snapshot()
    _render_snapshot(snapshot)

    if engine.running:
        time.sleep(refresh_seconds)
        st.rerun()


if __name__ == "__main__":
    main()
