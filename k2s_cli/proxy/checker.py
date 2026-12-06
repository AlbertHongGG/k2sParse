from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Sequence

import httpx

from ..models import HealthResult, ProxyEndpoint

TransportFactory = Callable[[ProxyEndpoint], httpx.AsyncBaseTransport] | None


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
    ) -> list[HealthResult]:
        sem = asyncio.Semaphore(max(1, concurrency))

        async def _run(ep: ProxyEndpoint) -> HealthResult:
            async with sem:
                return await self.check_one(ep)

        return await asyncio.gather(*(_run(ep) for ep in endpoints))
