from __future__ import annotations

import logging
import os
import signal
import sys
import time
from pathlib import Path
from typing import Optional

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from core.config import load_config
from core.logging_setup import configure_logging
from core.realtime_engine import RealTimeEngine
from core.runtime_state import RuntimeStateStore
from core.storage import Storage
from providers.provider_router import get_provider


def _load_env_file(path: Path) -> None:
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        row = line.strip()
        if not row or row.startswith("#") or "=" not in row:
            continue
        key, value = row.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        os.environ.setdefault(key, value)


def _env_bool(name: str, default: bool) -> bool:
    value = str(os.getenv(name, str(default))).strip().lower()
    return value in {"1", "true", "yes", "on"}


def _choose_symbol(provider, requested: Optional[str]) -> str:
    if requested:
        return requested
    symbols = provider.get_symbols()
    if not symbols:
        raise RuntimeError(f"No hay activos disponibles para {provider.name}.")
    return symbols[0]


def main() -> None:
    _load_env_file(PROJECT_ROOT / ".env")
    configure_logging(
        log_dir=os.getenv("LOG_DIR", "logs"),
        level=os.getenv("LOG_LEVEL", "INFO"),
    )
    logger = logging.getLogger("backend_service")

    config = load_config(PROJECT_ROOT / "config.toml")
    provider_name = os.getenv("BOT_PROVIDER", config.provider_default).strip().lower()
    interval = os.getenv("BOT_INTERVAL", "1m").strip()
    requested_symbol = os.getenv("BOT_SYMBOL")
    db_path = os.getenv("DB_PATH", "data/market_bot.db")
    state_path = os.getenv("STATE_PATH", "data/runtime_state.json")
    snapshot_interval = float(os.getenv("SNAPSHOT_INTERVAL_SEC", "1.0"))
    min_confidence = float(os.getenv("MIN_ANALYSIS_CONFIDENCE", "0.50"))
    min_entry = float(os.getenv("MIN_ENTRY_SCORE", "0.55"))
    enable_mtf = _env_bool("ENABLE_MTF_CONFIRMATION", True)

    logger.info(
        "Starting backend | provider=%s symbol=%s interval=%s min_conf=%.2f min_entry=%.2f mtf=%s",
        provider_name,
        requested_symbol or "<auto>",
        interval,
        min_confidence,
        min_entry,
        enable_mtf,
    )

    state_store = RuntimeStateStore(state_path)
    stop_requested = {"value": False}

    def _handle_stop(signum, _frame) -> None:  # type: ignore[no-untyped-def]
        logger.info("Signal %s received. Stopping backend loop.", signum)
        stop_requested["value"] = True

    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    backoff_s = 1.0
    engine: Optional[RealTimeEngine] = None

    while not stop_requested["value"]:
        try:
            provider = get_provider(provider_name, config=config)
            symbol = _choose_symbol(provider, requested_symbol)
            engine = RealTimeEngine(
                provider=provider,
                symbol=symbol,
                interval=interval,
                storage=Storage(db_path=db_path),
                enable_mtf_confirmation=enable_mtf,
                min_confidence=min_confidence,
                min_entry_score=min_entry,
            )
            engine.start()
            backoff_s = 1.0
            logger.info("Realtime engine started.")

            while not stop_requested["value"]:
                snapshot = engine.get_snapshot()
                state_store.write(snapshot)
                time.sleep(snapshot_interval)

            break
        except Exception as exc:
            logger.exception("Backend loop error: %s", exc)
            if engine is not None:
                try:
                    engine.stop()
                except Exception:
                    pass
                engine = None
            if stop_requested["value"]:
                break
            logger.warning("Restarting backend in %.1fs", backoff_s)
            time.sleep(backoff_s)
            backoff_s = min(backoff_s * 2.0, 60.0)
        finally:
            if engine is not None:
                try:
                    engine.stop()
                except Exception:
                    pass

    logger.info("Backend service stopped.")


if __name__ == "__main__":
    main()
