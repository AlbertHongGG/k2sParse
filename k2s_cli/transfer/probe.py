from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass

import httpx

from ..errors import TransferError
from ..models import ProxyEndpoint

TransportFactory = Callable[[ProxyEndpoint], httpx.AsyncBaseTransport] | None


@dataclass(frozen=True, slots=True)
class ProbeResult:
    total_size: int
    accept_ranges: bool


class RemoteProbe:
    """Determines remote file size and HTTP Range support via HEAD or bytes=0-0 fallback."""

    def __init__(
        self,
        *,
        user_agent: str = "k2s-cli/0.1",
        timeout_sec: float = 20.0,
        transport_factory: TransportFactory = None,
    ) -> None:
        self.user_agent = user_agent
        self.timeout_sec = timeout_sec
        self.transport_factory = transport_factory

    def _build_client(self, proxy: ProxyEndpoint) -> httpx.AsyncClient:
        kwargs: dict[str, object] = {
            "timeout": self.timeout_sec,
            "headers": {"User-Agent": self.user_agent},
            "follow_redirects": True,
        }
        if self.transport_factory is not None:
            kwargs["transport"] = self.transport_factory(proxy)
        elif proxy.httpx_proxy is not None:
            kwargs["proxy"] = proxy.httpx_proxy
        return httpx.AsyncClient(**kwargs)  # type: ignore[arg-type]

    async def inspect(self, url: str, proxy: ProxyEndpoint) -> ProbeResult:
        hard_timeout = self.timeout_sec + min(2.0, self.timeout_sec)

        async def _run() -> ProbeResult:
            async with self._build_client(proxy) as client:
                head_resp = await client.head(url)
                if head_resp.status_code < 400:
                    cl = head_resp.headers.get("Content-Length")
                    accept = head_resp.headers.get("Accept-Ranges", "").lower() == "bytes"
                    if cl is not None and cl.isdigit():
                        return ProbeResult(total_size=int(cl), accept_ranges=accept)

                probe_resp = await client.get(url, headers={"Range": "bytes=0-0"})
                if probe_resp.status_code == 206:
                    content_range = probe_resp.headers.get("Content-Range", "")
                    if "/" in content_range:
                        total_str = content_range.rsplit("/", 1)[-1]
                        if total_str.isdigit():
                            return ProbeResult(total_size=int(total_str), accept_ranges=True)

                cl = probe_resp.headers.get("Content-Length")
                if cl is not None and cl.isdigit():
                    return ProbeResult(total_size=int(cl), accept_ranges=False)

            raise TransferError("Unable to determine remote file size.")

        return await asyncio.wait_for(_run(), timeout=hard_timeout)
