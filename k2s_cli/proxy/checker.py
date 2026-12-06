from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Sequence

import httpx

from ..models import HealthResult, ProxyEndpoint, ProxyScheme
from .base import CheckProgressCallback

TransportFactory = Callable[[ProxyEndpoint], httpx.AsyncBaseTransport] | None

_SCHEME_PRIORITY: dict[ProxyScheme, int] = {
    ProxyScheme.SOCKS5: 0,
    ProxyScheme.SOCKS5H: 0,
    ProxyScheme.HTTPS: 1,
    ProxyScheme.HTTP: 2,
    ProxyScheme.DIRECT: 3,
}


def prioritize_endpoints(endpoints: Sequence[ProxyEndpoint]) -> list[ProxyEndpoint]:
    """Order endpoints so higher-yield schemes (SOCKS5) are checked before HTTP."""
    return sorted(endpoints, key=lambda ep: _SCHEME_PRIORITY.get(ep.scheme, 99))


class K2SProxyChecker:
    """Checks whether candidate proxies can reach the K2S API v2 test endpoint."""

    def __init__(
        self,
        *,
        domain: str = "k2s.cc",
        timeout_sec: float = 5.0,
        transport_factory: TransportFactory = None,
    ) -> None:
        self.test_url = f"https://{domain}/api/v2/test"
        self.timeout_sec = timeout_sec
        self.transport_factory = transport_factory

    async def check_one(self, endpoint: ProxyEndpoint) -> HealthResult:
        started = time.monotonic()
        kwargs: dict[str, object] = {
            "timeout": self.timeout_sec,
            "http2": False,
        }
        if self.transport_factory is not None:
            kwargs["transport"] = self.transport_factory(endpoint)
        elif endpoint.httpx_proxy is not None:
            kwargs["proxy"] = endpoint.httpx_proxy

        try:
            async with httpx.AsyncClient(**kwargs) as client:  # type: ignore[arg-type]
                resp = await client.post(self.test_url, json={})
                if resp.status_code == 200:
                    data = resp.json()
                    if data.get("status") == "success":
                        latency = (time.monotonic() - started) * 1000.0
                        return HealthResult(endpoint=endpoint, ok=True, latency_ms=latency)
                return HealthResult(
                    endpoint=endpoint,
                    ok=False,
                    error=f"Unexpected HTTP {resp.status_code}",
                )
        except Exception as exc:
            return HealthResult(endpoint=endpoint, ok=False, error=str(exc))

    async def check_many(
        self,
        endpoints: Sequence[ProxyEndpoint],
        *,
        concurrency: int = 50,
        target_healthy: int | None = None,
        on_progress: CheckProgressCallback | None = None,
    ) -> list[HealthResult]:
        if not endpoints:
            return []

        ordered = prioritize_endpoints(endpoints)
        total = len(ordered)
        sem = asyncio.Semaphore(max(1, concurrency))

        async def _run(ep: ProxyEndpoint) -> HealthResult:
            async with sem:
                return await self.check_one(ep)

        tasks = [asyncio.create_task(_run(ep)) for ep in ordered]
        results: list[HealthResult] = []
        checked = 0
        healthy = 0

        try:
            for fut in asyncio.as_completed(tasks):
                res = await fut
                results.append(res)
                checked += 1
                if res.ok:
                    healthy += 1
                if on_progress is not None:
                    on_progress(checked, total, healthy)
                if target_healthy is not None and target_healthy > 0 and healthy >= target_healthy:
                    break
        finally:
            pending = [t for t in tasks if not t.done()]
            for t in pending:
                t.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)

        return results
