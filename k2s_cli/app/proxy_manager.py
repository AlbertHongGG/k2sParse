from __future__ import annotations

from collections.abc import Callable

import httpx

from ..config import AppConfig
from ..models import HealthResult, ProxyEndpoint
from ..proxy import (
    CachedProxyEntry,
    CheckProgressCallback,
    K2SProxyChecker,
    ProxyCache,
    ProxyChecker,
    ProxyPool,
    create_source,
)

StatusCallback = Callable[[str], None]


def _emit(cb: StatusCallback | None, message: str) -> None:
    if cb is not None:
        cb(message)


class ProxyManager:
    """Coordinates cache-first proxy loading, online sources, and eligibility checking."""

    def __init__(
        self,
        config: AppConfig,
        *,
        checker: ProxyChecker | None = None,
    ) -> None:
        self.config = config
        self.cache = ProxyCache(config.proxy_cache_file, ttl_sec=config.proxy_cache_ttl_sec)
        self._checker = checker

    def _get_checker(self, *, probe_file_id: str | None = None) -> ProxyChecker:
        if self._checker is not None:
            return self._checker
        return K2SProxyChecker(
            domain=self.config.api_domain,
            timeout_sec=self.config.proxy_check_timeout_sec,
            probe_file_id=probe_file_id,
        )

    def _save_healthy(self, results: list[HealthResult]) -> None:
        healthy = [
            CachedProxyEntry(endpoint=r.endpoint, latency_ms=r.latency_ms)
            for r in results
            if r.ok
        ]
        healthy.sort(key=lambda e: e.latency_ms if e.latency_ms is not None else 9999.0)
        self.cache.save(healthy)

    async def recheck_cached(
        self,
        *,
        concurrency: int | None = None,
        probe_file_id: str | None = None,
        save_cache: bool = True,
        on_status: StatusCallback | None = None,
        on_progress: CheckProgressCallback | None = None,
    ) -> list[HealthResult]:
        entries = self.cache.load(ignore_ttl=True)
        if not entries:
            _emit(on_status, "No cached proxies to recheck.")
            return []

        endpoints = [e.endpoint for e in entries]
        _emit(on_status, f"Checking {len(endpoints)} cached proxies...")
        results = await self._get_checker(probe_file_id=probe_file_id).check_many(
            endpoints,
            concurrency=concurrency or self.config.proxy_check_concurrency,
            on_progress=on_progress,
        )
        if save_cache:
            self._save_healthy(results)
        return results

    async def refresh(
        self,
        *,
        sources: list[str],
        concurrency: int | None = None,
        target_healthy: int | None = None,
        probe_file_id: str | None = None,
        save_cache: bool = True,
        on_status: StatusCallback | None = None,
        on_progress: CheckProgressCallback | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> list[HealthResult]:
        candidates: list[ProxyEndpoint] = []
        seen: set[str] = set()

        async def _fetch_all(client: httpx.AsyncClient) -> None:
            for name in sources:
                _emit(on_status, f"Fetching proxies from {name}...")
                provider = create_source(name)
                fetched = await provider.fetch(client)
                _emit(on_status, f"Fetched {len(fetched)} candidates from {name}.")
                for ep in fetched:
                    if ep.uri not in seen:
                        seen.add(ep.uri)
                        candidates.append(ep)

        if http_client is not None:
            await _fetch_all(http_client)
        else:
            async with httpx.AsyncClient(timeout=self.config.request_timeout_sec) as client:
                await _fetch_all(client)

        if not candidates:
            return []

        _emit(on_status, f"Checking up to {len(candidates)} candidate proxies...")
        results = await self._get_checker(probe_file_id=probe_file_id).check_many(
            candidates,
            concurrency=concurrency or self.config.proxy_check_concurrency,
            target_healthy=target_healthy,
            on_progress=on_progress,
        )

        if save_cache:
            self._save_healthy(results)

        return results

    async def build_pool(
        self,
        *,
        sources: list[str] | None = None,
        refresh: bool = False,
        include_direct: bool = True,
        target_healthy: int | None = None,
        probe_file_id: str | None = None,
        on_status: StatusCallback | None = None,
        on_progress: CheckProgressCallback | None = None,
    ) -> ProxyPool:
        endpoints: list[ProxyEndpoint] = []
        latencies: dict[str, float] = {}

        if not refresh:
            fresh_entries = self.cache.load(ignore_ttl=False)
            if fresh_entries and probe_file_id is None:
                _emit(on_status, f"Using {len(fresh_entries)} cached healthy proxies.")
                for entry in fresh_entries:
                    endpoints.append(entry.endpoint)
                    if entry.latency_ms is not None:
                        latencies[entry.endpoint.uri] = entry.latency_ms
                return ProxyPool(
                    endpoints,
                    include_direct=include_direct,
                    initial_latencies=latencies,
                )

            cached_entries = fresh_entries or self.cache.load(ignore_ttl=True)
            if cached_entries:
                rechecked = await self.recheck_cached(
                    probe_file_id=probe_file_id,
                    save_cache=True,
                    on_status=on_status,
                    on_progress=on_progress,
                )
                for r in rechecked:
                    if r.ok:
                        endpoints.append(r.endpoint)
                        if r.latency_ms is not None:
                            latencies[r.endpoint.uri] = r.latency_ms
                if endpoints:
                    _emit(on_status, f"Found {len(endpoints)} eligible proxies from cache.")
                    return ProxyPool(
                        endpoints,
                        include_direct=include_direct,
                        initial_latencies=latencies,
                    )

        if sources:
            results = await self.refresh(
                sources=sources,
                target_healthy=target_healthy,
                probe_file_id=probe_file_id,
                save_cache=True,
                on_status=on_status,
                on_progress=on_progress,
            )
            for r in results:
                if r.ok:
                    endpoints.append(r.endpoint)
                    if r.latency_ms is not None:
                        latencies[r.endpoint.uri] = r.latency_ms

        return ProxyPool(
            endpoints,
            include_direct=include_direct,
            initial_latencies=latencies,
        )
