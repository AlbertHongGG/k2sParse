from __future__ import annotations

from collections.abc import Callable

from .protocol import ProxyProvider
from .providers import EnvProvider, GeoNodeProvider, ProxyScrapeV4Provider

ProviderFactory = Callable[[], ProxyProvider]

_REGISTRY: dict[str, ProviderFactory] = {
    "env": EnvProvider,
    "proxyscrape": ProxyScrapeV4Provider,
    "geonode": GeoNodeProvider,
}

PROVIDER_NAMES: tuple[str, ...] = tuple(_REGISTRY.keys())


def build_provider(name: str) -> ProxyProvider:
    key = name.strip().lower()
    factory = _REGISTRY.get(key)
    if factory is None:
        available = ", ".join(PROVIDER_NAMES)
        raise ValueError(f"Unknown proxy source {name!r}. Available: {available}")
    return factory()
