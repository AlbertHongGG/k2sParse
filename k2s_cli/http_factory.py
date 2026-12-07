from __future__ import annotations

from collections.abc import Callable
from typing import Any

import httpx

from .models import ProxyEndpoint

TransportFactory = Callable[[ProxyEndpoint], httpx.AsyncBaseTransport] | None


def build_async_client(
    proxy: ProxyEndpoint,
    *,
    timeout: float | httpx.Timeout,
    user_agent: str | None = None,
    http2: bool = False,
    follow_redirects: bool = True,
    transport_factory: TransportFactory = None,
) -> httpx.AsyncClient:
    """Create a configured httpx.AsyncClient for a given ProxyEndpoint or DIRECT."""
    kwargs: dict[str, Any] = {
        "timeout": timeout,
        "http2": http2,
        "follow_redirects": follow_redirects,
    }
    if user_agent:
        kwargs["headers"] = {"User-Agent": user_agent}
    if transport_factory is not None:
        kwargs["transport"] = transport_factory(proxy)
    elif proxy.httpx_proxy is not None:
        kwargs["proxy"] = proxy.httpx_proxy
    return httpx.AsyncClient(**kwargs)
