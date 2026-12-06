from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable, Sequence

import httpx

from ..models import HealthResult, ProxyEndpoint, ProxyScheme
from .base import CheckProgressCallback

logger = logging.getLogger(__name__)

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
    """Checks proxy connectivity and optional K2S download eligibility."""

    def __init__(
        self,
        *,
        domain: str = "k2s.cc",
        timeout_sec: float = 5.0,
        probe_file_id: str | None = None,
        transport_factory: TransportFactory = None,
    ) -> None:
        self.base_url = f"https://{domain}/api/v2"
        self.timeout_sec = timeout_sec
        self.probe_file_id = probe_file_id
        self.transport_factory = transport_factory

    def _evaluate_response(
        self,
        endpoint: ProxyEndpoint,
        resp: httpx.Response,
        latency_ms: float,
    ) -> HealthResult:
        try:
            data = resp.json()
        except ValueError:
            return HealthResult(
                endpoint=endpoint,
                ok=False,
                error=f"Non-JSON HTTP {resp.status_code}",
            )

        if not isinstance(data, dict):
            return HealthResult(
                endpoint=endpoint,
                ok=False,
                error=f"Unexpected JSON type HTTP {resp.status_code}",
            )

        if self.probe_file_id is None:
            if resp.status_code == 200 and data.get("status") == "success":
                return HealthResult(endpoint=endpoint, ok=True, latency_ms=latency_ms)
            return HealthResult(
                endpoint=endpoint,
                ok=False,
                error=f"Unexpected HTTP {resp.status_code}",
            )

        if resp.status_code == 200 and data.get("status") == "success":
            return HealthResult(endpoint=endpoint, ok=True, latency_ms=latency_ms)

        err_code = data.get("errorCode") or data.get("code")
        if err_code in {30, 31}:
            return HealthResult(endpoint=endpoint, ok=True, latency_ms=latency_ms)
        if err_code == 42:
            return HealthResult(endpoint=endpoint, ok=False, error="IP blocked (errorCode 42)")
        if err_code == 41:
            return HealthResult(endpoint=endpoint, ok=False, error="IP in cooldown (errorCode 41)")
        return HealthResult(
            endpoint=endpoint,
            ok=False,
            error=f"API error {err_code}: {data.get('message', '')}",
        )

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

        url = f"{self.base_url}/getUrl" if self.probe_file_id else f"{self.base_url}/test"
        payload = {"file_id": self.probe_file_id} if self.probe_file_id else {}
        hard_timeout = self.timeout_sec + min(1.5, self.timeout_sec)

        async def _probe() -> HealthResult:
            async with httpx.AsyncClient(**kwargs) as client:  # type: ignore[arg-type]
                resp = await client.post(url, json=payload)
                latency = (time.monotonic() - started) * 1000.0
                return self._evaluate_response(endpoint, resp, latency)

        try:
            result = await asyncio.wait_for(_probe(), timeout=hard_timeout)
        except TimeoutError:
            result = HealthResult(endpoint=endpoint, ok=False, error="HardTimeout")
        except Exception as exc:
            detail = f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
            result = HealthResult(endpoint=endpoint, ok=False, error=detail)

        logger.debug(
            "Check %s -> ok=%s err=%s (%.0fms)",
            endpoint.label,
            result.ok,
            result.error,
            (time.monotonic() - started) * 1000.0,
        )
        return result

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
