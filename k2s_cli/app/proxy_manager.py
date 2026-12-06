from __future__ import annotations

import httpx

from ..config import AppConfig
from ..models import HealthResult, ProxyEndpoint
from ..proxy import (
    CachedProxyEntry,
    K2SProxyChecker,
    ProxyCache,
    ProxyPool,
    create_source,
)


class ProxyManager:
    """Coordinates online proxy sources, health checking, caching, and pool construction."""

    def __init__(self, config: AppConfig) -> None:
        self.config = config
        self.cache = ProxyCache(config.proxy_cache_file, ttl_sec=config.proxy_cache_ttl_sec)

    async def refresh(
        self,
        *,
        sources: list[str],
        concurrency: int | None = None,
        save_cache: bool = True,
    ) -> list[HealthResult]:
        candidates: list[ProxyEndpoint] = []
        seen: set[str] = set()

        async with httpx.AsyncClient(timeout=self.config.request_timeout_sec) as http:
            for name in sources:
                provider = create_source(name)
                for ep in await provider.fetch(http):
                    if ep.uri not in seen:
                        seen.add(ep.uri)
                        candidates.append(ep)

        if not candidates:
            return []

        checker = K2SProxyChecker(
            domain=self.config.api_domain,
            timeout_sec=self.config.proxy_check_timeout_sec,
        )
        results = await checker.check_many(
            candidates,
            concurrency=concurrency or self.config.proxy_check_concurrency,
        )

        if save_cache:
            healthy = [
                CachedProxyEntry(endpoint=r.endpoint, latency_ms=r.latency_ms)
                for r in results
                if r.ok
            ]
            healthy.sort(key=lambda e: e.latency_ms if e.latency_ms is not None else 9999.0)
            self.cache.save(healthy)

        return results

    async def build_pool(
        self,
        *,
        sources: list[str] | None = None,
        use_cache: bool = True,
        include_direct: bool = True,
    ) -> ProxyPool:
        endpoints: list[ProxyEndpoint] = []
        latencies: dict[str, float] = {}

        if sources:
            results = await self.refresh(sources=sources, save_cache=True)
            for r in results:
                if r.ok:
                    endpoints.append(r.endpoint)
                    if r.latency_ms is not None:
                        latencies[r.endpoint.uri] = r.latency_ms
        elif use_cache:
            for entry in self.cache.load():
                endpoints.append(entry.endpoint)
                if entry.latency_ms is not None:
                    latencies[entry.endpoint.uri] = entry.latency_ms

        return ProxyPool(
            endpoints,
            include_direct=include_direct,
            initial_latencies=latencies,
        )
