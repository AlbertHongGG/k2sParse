from __future__ import annotations

import json

import httpx
import pytest

from k2s_cli.errors import NoWorkingProxyError
from k2s_cli.models import DIRECT, ProxyEndpoint
from k2s_cli.proxy.cache import CachedProxyEntry, ProxyCache
from k2s_cli.proxy.checker import K2SProxyChecker
from k2s_cli.proxy.pool import ProxyPool
from k2s_cli.proxy.providers import (
    FileProvider,
    GeoNodeProvider,
    ProxyScrapeV4Provider,
    StaticProvider,
)
from k2s_cli.proxy.registry import PROVIDER_NAMES, build_provider


async def test_static_and_file_providers(tmp_path):
    static = StaticProvider(["1.2.3.4:8080", "socks5://5.6.7.8:1080", "1.2.3.4:8080"])
    async with httpx.AsyncClient() as client:
        eps = await static.fetch(client)
    assert [e.uri for e in eps] == ["http://1.2.3.4:8080", "socks5://5.6.7.8:1080"]

    pfile = tmp_path / "proxies.txt"
    pfile.write_text("# comment\n\n9.9.9.9:3128 # inline\nsocks5://10.0.0.1:1080\nbad-line\n")
    fp = FileProvider(pfile)
    async with httpx.AsyncClient() as client:
        feps = await fp.fetch(client)
    assert [e.uri for e in feps] == ["http://9.9.9.9:3128", "socks5://10.0.0.1:1080"]


async def test_proxyscrape_v4_and_geonode_providers():
    def handler(request: httpx.Request) -> httpx.Response:
        if "proxyscrape" in request.url.host:
            proto = request.url.params.get("protocol")
            if proto == "http":
                return httpx.Response(200, text="http://1.1.1.1:80\nhttp://2.2.2.2:8080\n")
            return httpx.Response(200, text="socks5://3.3.3.3:1080\n")
        if "geonode" in request.url.host:
            return httpx.Response(
                200,
                json={"data": [{"ip": "4.4.4.4", "port": "1080", "protocols": ["socks5"]}]},
            )
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        ps = await ProxyScrapeV4Provider().fetch(client)
        gn = await GeoNodeProvider().fetch(client)

    assert [e.uri for e in ps] == [
        "http://1.1.1.1:80",
        "http://2.2.2.2:8080",
        "socks5://3.3.3.3:1080",
    ]
    assert [e.uri for e in gn] == ["socks5://4.4.4.4:1080"]


def test_registry_build():
    for name in PROVIDER_NAMES:
        provider = build_provider(name)
        assert provider.name == name
    with pytest.raises(ValueError):
        build_provider("nonexistent")


async def test_k2s_proxy_checker():
    good = ProxyEndpoint.parse("http://1.1.1.1:8080")
    bad = ProxyEndpoint.parse("socks5://2.2.2.2:1080")

    def factory(ep: ProxyEndpoint) -> httpx.AsyncBaseTransport:
        def handler(request: httpx.Request) -> httpx.Response:
            if ep == good:
                return httpx.Response(200, json={"status": "success", "code": 200})
            return httpx.Response(503, text="Service Unavailable")

        return httpx.MockTransport(handler)

    checker = K2SProxyChecker(transport_factory=factory)
    results = await checker.check_many([good, bad], concurrency=2)
    assert results[0].ok is True and results[0].latency_ms is not None
    assert results[1].ok is False


def test_proxy_cache_roundtrip_and_ttl(tmp_path):
    cache_file = tmp_path / "proxies.json"
    cache = ProxyCache(cache_file, ttl_sec=60)
    ep = ProxyEndpoint.parse("socks5://10.0.0.2:1080")
    cache.save([CachedProxyEntry(ep, 42.5), CachedProxyEntry(DIRECT, 10.0)])

    loaded = cache.load()
    assert len(loaded) == 1
    assert loaded[0].endpoint.uri == "socks5://10.0.0.2:1080"
    assert loaded[0].latency_ms == 42.5

    raw = json.loads(cache_file.read_text(encoding="utf-8"))
    raw["updated_at"] = 0.0
    cache_file.write_text(json.dumps(raw), encoding="utf-8")
    assert cache.load() == []
    assert len(cache.load(ignore_ttl=True)) == 1


async def test_proxy_pool_lease_and_cooldown():
    p1 = ProxyEndpoint.parse("http://1.1.1.1:80")
    p2 = ProxyEndpoint.parse("socks5://2.2.2.2:1080")
    pool = ProxyPool(
        [p1, p2],
        include_direct=False,
        initial_latencies={p1.uri: 10.0, p2.uri: 50.0},
    )

    async with pool.acquire() as lease1:
        assert lease1.endpoint == p1
        lease1.mark_failure(cooldown_sec=30.0)

    async with pool.acquire() as lease2:
        assert lease2.endpoint == p2
        lease2.mark_success(20.0)

    assert pool.available_count() == 1

    async with pool.acquire() as lease3:
        assert lease3.endpoint == p2
        lease3.mark_failure(cooldown_sec=30.0)

    with pytest.raises(NoWorkingProxyError):
        async with pool.acquire(wait_timeout=0.05):
            pass
