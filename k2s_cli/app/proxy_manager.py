from __future__ import annotations

import logging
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
    source_names,
)

logger = logging.getLogger(__name__)

StatusCallback = Callable[[str], None]


def _emit(cb: StatusCallback | None, message: str) -> None:
    if cb is not None:
        cb(message)


class ProxyManager:
    """Coordinates cache-first proxy loading, online auto-replenish, and health checking."""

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

    def _save_entries(self, entries: list[CachedProxyEntry]) -> None:
        deduped: dict[str, CachedProxyEntry] = {}
        for e in entries:
            if e.endpoint.uri not in deduped:
                deduped[e.endpoint.uri] = e
        sorted_entries = sorted(
            deduped.values(),
            key=lambda e: e.latency_ms if e.latency_ms is not None else 9999.0,
        )
        self.cache.save(sorted_entries)

    def _save_healthy(self, results: list[HealthResult]) -> None:
        self._save_entries(
            [
                CachedProxyEntry(endpoint=r.endpoint, latency_ms=r.latency_ms)
                for r in results
                if r.ok
            ]
        )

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
        exclude_uris: set[str] | None = None,
        save_cache: bool = True,
        on_status: StatusCallback | None = None,
        on_progress: CheckProgressCallback | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> list[HealthResult]:
        candidates: list[ProxyEndpoint] = []
        seen: set[str] = set(exclude_uris or ())

        async def _fetch_all(client: httpx.AsyncClient) -> None:
            for name in sources:
                _emit(on_status, f"Fetching proxies from {name}...")
                try:
                    provider = create_source(name)
                    fetched = await provider.fetch(client)
                except Exception as exc:
                    logger.debug("Failed fetching source %s: %s: %s", name, type(exc).__name__, exc)
                    _emit(on_status, f"Warning: failed to fetch {name} ({type(exc).__name__}).")
                    continue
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
        min_healthy: int = 0,
        probe_file_id: str | None = None,
        on_status: StatusCallback | None = None,
        on_progress: CheckProgressCallback | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> ProxyPool:
        healthy_entries: list[CachedProxyEntry] = []

        if not refresh:
            fresh_entries = self.cache.load(ignore_ttl=False)
            if fresh_entries and probe_file_id is None:
                _emit(on_status, f"Using {len(fresh_entries)} cached healthy proxies.")
                healthy_entries = fresh_entries
            else:
                cached_entries = fresh_entries or self.cache.load(ignore_ttl=True)
                if cached_entries:
                    rechecked = await self.recheck_cached(
                        probe_file_id=probe_file_id,
                        save_cache=True,
                        on_status=on_status,
                        on_progress=on_progress,
                    )
                    healthy_entries = [
                        CachedProxyEntry(endpoint=r.endpoint, latency_ms=r.latency_ms)
                        for r in rechecked
                        if r.ok
                    ]

        needs_replenish = refresh or (min_healthy > 0 and len(healthy_entries) < min_healthy)
        active_sources = sources if sources else (list(source_names()) if needs_replenish else [])

        if (needs_replenish or (not healthy_entries and sources)) and active_sources:
            if not refresh and healthy_entries and min_healthy > 0:
                _emit(
                    on_status,
                    f"Only {len(healthy_entries)} eligible proxies in cache "
                    f"(min {min_healthy}); replenishing online...",
                )
            need = (
                max(1, target_healthy - len(healthy_entries))
                if target_healthy is not None
                else None
            )
            results = await self.refresh(
                sources=active_sources,
                target_healthy=need,
                probe_file_id=probe_file_id,
                exclude_uris={e.endpoint.uri for e in healthy_entries},
                save_cache=False,
                on_status=on_status,
                on_progress=on_progress,
                http_client=http_client,
            )
            for r in results:
                if r.ok:
                    healthy_entries.append(
                        CachedProxyEntry(endpoint=r.endpoint, latency_ms=r.latency_ms)
                    )
            self._save_entries(healthy_entries)

        if healthy_entries:
            _emit(on_status, f"Ready with {len(healthy_entries)} eligible proxies.")

        endpoints = [e.endpoint for e in healthy_entries]
        latencies = {
            e.endpoint.uri: e.latency_ms
            for e in healthy_entries
            if e.latency_ms is not None
        }
        return ProxyPool(
            endpoints,
            include_direct=include_direct,
            initial_latencies=latencies,
            max_in_flight_per_proxy=self.config.max_in_flight_per_proxy,
        )
