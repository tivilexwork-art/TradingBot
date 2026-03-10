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
        return IQOptionProvider(
            email=getattr(config, "iqoption_email", None),
            password=getattr(config, "iqoption_password", None),
        )

    raise ValueError(f"Unknown provider: {name}")
