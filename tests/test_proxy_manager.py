from __future__ import annotations

import json

from k2s_cli.app import ProxyManager
from k2s_cli.config import AppConfig
from k2s_cli.models import HealthResult, ProxyEndpoint
from k2s_cli.proxy import CachedProxyEntry


class _FakeChecker:
    def __init__(self, ok_uris: set[str]) -> None:
        self.ok_uris = ok_uris
        self.calls: list[list[str]] = []

    async def check_many(
        self,
        endpoints,
        *,
        concurrency: int = 50,
        target_healthy: int | None = None,
        on_progress=None,
    ) -> list[HealthResult]:
        self.calls.append([ep.uri for ep in endpoints])
        results: list[HealthResult] = []
        for idx, ep in enumerate(endpoints, start=1):
            ok = ep.uri in self.ok_uris
            results.append(HealthResult(endpoint=ep, ok=ok, latency_ms=12.0 if ok else None))
            if on_progress is not None:
                on_progress(idx, len(endpoints), sum(1 for r in results if r.ok))
        return results


async def test_build_pool_uses_fresh_cache_without_checking(tmp_path):
    cfg = AppConfig(cache_dir=tmp_path, config_dir=tmp_path, proxy_cache_ttl_sec=600)
    checker = _FakeChecker(set())
    manager = ProxyManager(cfg, checker=checker)

    ep = ProxyEndpoint.parse("socks5://1.2.3.4:1080")
    manager.cache.save([CachedProxyEntry(ep, 25.0)])

    statuses: list[str] = []
    pool = await manager.build_pool(
        sources=["proxyscrape"],
        refresh=False,
        include_direct=False,
        on_status=statuses.append,
    )

    assert len(pool) == 1
    assert checker.calls == []
    assert any("Using 1 cached" in s for s in statuses)


async def test_build_pool_rechecks_expired_cache_before_fetching_sources(tmp_path):
    cfg = AppConfig(cache_dir=tmp_path, config_dir=tmp_path, proxy_cache_ttl_sec=600)
    ep_ok = ProxyEndpoint.parse("socks5://1.2.3.4:1080")
    ep_dead = ProxyEndpoint.parse("http://9.9.9.9:8080")
    checker = _FakeChecker({ep_ok.uri})
    manager = ProxyManager(cfg, checker=checker)
    manager.cache.save([CachedProxyEntry(ep_ok, 10.0), CachedProxyEntry(ep_dead, 20.0)])

    # Expire cache manually
    raw = json.loads(cfg.proxy_cache_file.read_text(encoding="utf-8"))
    raw["updated_at"] = 0.0
    cfg.proxy_cache_file.write_text(json.dumps(raw), encoding="utf-8")

    pool = await manager.build_pool(
        sources=["proxyscrape"],
        refresh=False,
        include_direct=False,
    )

    assert len(pool) == 1
    assert len(checker.calls) == 1
    assert set(checker.calls[0]) == {ep_ok.uri, ep_dead.uri}
    # Cache was pruned to only the healthy proxy
    reloaded = manager.cache.load()
    assert [e.endpoint.uri for e in reloaded] == [ep_ok.uri]


async def test_build_pool_auto_replenishes_below_min_healthy(tmp_path):
    import httpx

    cfg = AppConfig(cache_dir=tmp_path, config_dir=tmp_path, proxy_cache_ttl_sec=600)
    ep_cached = ProxyEndpoint.parse("socks5://1.1.1.1:1080")
    ep_new1 = ProxyEndpoint.parse("socks5://2.2.2.2:1080")
    ep_new2 = ProxyEndpoint.parse("socks5://3.3.3.3:1080")

    checker = _FakeChecker({ep_cached.uri, ep_new1.uri, ep_new2.uri})
    manager = ProxyManager(cfg, checker=checker)
    manager.cache.save([CachedProxyEntry(ep_cached, 10.0)])

    def handler(request: httpx.Request) -> httpx.Response:
        if "proxyscrape" in request.url.host:
            if request.url.params.get("protocol") == "socks5":
                return httpx.Response(200, text=f"{ep_new1.uri}\n{ep_new2.uri}\n")
            return httpx.Response(200, text="")
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        pool = await manager.build_pool(
            sources=["proxyscrape"],
            refresh=False,
            include_direct=False,
            min_healthy=3,
            target_healthy=3,
            probe_file_id="3157e50285e33",
            http_client=http,
        )

    assert len(pool) == 3
    reloaded = {e.endpoint.uri for e in manager.cache.load()}
    assert reloaded == {ep_cached.uri, ep_new1.uri, ep_new2.uri}


async def test_build_pool_propagates_max_in_flight_per_proxy(tmp_path):
    cfg = AppConfig(
        cache_dir=tmp_path,
        config_dir=tmp_path,
        proxy_cache_ttl_sec=600,
        max_in_flight_per_proxy=3,
    )
    ep = ProxyEndpoint.parse("socks5://1.1.1.1:1080")
    manager = ProxyManager(cfg, checker=_FakeChecker({ep.uri}))
    manager.cache.save([CachedProxyEntry(ep, 10.0)])

    pool = await manager.build_pool(refresh=False, include_direct=False)
    assert pool.max_in_flight_per_proxy == 3
    assert pool.effective_capacity() == 3
