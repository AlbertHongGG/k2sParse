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
