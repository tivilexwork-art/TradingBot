from __future__ import annotations

import os

from .base_provider import MarketProvider
from .binance_provider import BinanceProvider
from .bybit_provider import BybitProvider
from .iqoption_provider import IQOptionProvider


def get_provider(name: str, config=None) -> MarketProvider:
    provider_name = (name or "").strip().lower()

    if provider_name == "bybit":
        bybit_category = os.getenv("BYBIT_CATEGORY", getattr(config, "bybit_category", "spot"))
        return BybitProvider(
            api_key=getattr(config, "bybit_api_key", None),
            api_secret=getattr(config, "bybit_api_secret", None),
            category=bybit_category,
        )

    if provider_name == "binance":
        return BinanceProvider()

    if provider_name == "iqoption":
        account_type = os.getenv("IQOPTION_ACCOUNT_TYPE", "PRACTICE")
        prefer_stream = str(os.getenv("IQOPTION_PREFER_STREAM", "true")).strip().lower() in {"1", "true", "yes"}
        poll_interval_sec = float(os.getenv("IQOPTION_POLL_INTERVAL_SEC", "0.6"))
        active_cache_ttl = int(os.getenv("IQOPTION_ACTIVE_CACHE_TTL_SEC", "300"))
        return IQOptionProvider(
            email=getattr(config, "iqoption_email", None),
            password=getattr(config, "iqoption_password", None),
            account_type=account_type,
            prefer_realtime_stream=prefer_stream,
            poll_interval_sec=poll_interval_sec,
            active_cache_ttl_sec=active_cache_ttl,
        )

    raise ValueError(f"Unknown provider: {name}")
