from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
from typing import Optional

try:
    import tomllib  # Python 3.11+
except ModuleNotFoundError:  # pragma: no cover - depends on runtime
    import tomli as tomllib


@dataclass(frozen=True)
class AppConfig:
    provider_default: str = "bybit"
    bybit_api_key: Optional[str] = None
    bybit_api_secret: Optional[str] = None
    bybit_category: str = "spot"
    iqoption_email: Optional[str] = None
    iqoption_password: Optional[str] = None


def load_config(path: str | Path = "config.toml") -> AppConfig:
    file_path = Path(path)
    if not file_path.exists():
        return AppConfig(
            provider_default=os.getenv("BOT_PROVIDER", "bybit"),
            bybit_api_key=os.getenv("BYBIT_API_KEY") or None,
            bybit_api_secret=os.getenv("BYBIT_API_SECRET") or None,
            bybit_category=os.getenv("BYBIT_CATEGORY", "spot"),
            iqoption_email=os.getenv("IQOPTION_EMAIL") or None,
            iqoption_password=os.getenv("IQOPTION_PASSWORD") or None,
        )

    data = tomllib.loads(file_path.read_text(encoding="utf-8"))
    provider = data.get("provider", {}) or {}
    bybit = data.get("bybit", {}) or {}
    iqoption = data.get("iqoption", {}) or {}

    return AppConfig(
        provider_default=os.getenv("BOT_PROVIDER", provider.get("default", "bybit")),
        bybit_api_key=os.getenv("BYBIT_API_KEY", bybit.get("api_key") or "") or None,
        bybit_api_secret=os.getenv("BYBIT_API_SECRET", bybit.get("api_secret") or "") or None,
        bybit_category=os.getenv("BYBIT_CATEGORY", bybit.get("category", "spot")),
        iqoption_email=os.getenv("IQOPTION_EMAIL", iqoption.get("email") or "") or None,
        iqoption_password=os.getenv("IQOPTION_PASSWORD", iqoption.get("password") or "") or None,
    )
