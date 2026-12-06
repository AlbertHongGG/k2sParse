from __future__ import annotations

import os
from collections.abc import Iterable
from pathlib import Path

import httpx

from ..models import ProxyEndpoint


def _dedupe(endpoints: Iterable[ProxyEndpoint]) -> list[ProxyEndpoint]:
    seen: set[str] = set()
    result: list[ProxyEndpoint] = []
    for ep in endpoints:
        if ep.uri not in seen:
            seen.add(ep.uri)
            result.append(ep)
    return result


class StaticProvider:
    """Provides explicitly supplied proxy URIs."""

    name = "static"

    def __init__(self, raw_proxies: Iterable[str], *, source: str = "static") -> None:
        self._endpoints = [
            ProxyEndpoint.parse(raw, source=source) for raw in raw_proxies if raw.strip()
        ]

    async def fetch(self, client: httpx.AsyncClient) -> list[ProxyEndpoint]:
        return _dedupe(self._endpoints)


class EnvProvider:
    """Reads standard HTTP_PROXY / HTTPS_PROXY / ALL_PROXY environment variables."""

    name = "env"

    async def fetch(self, client: httpx.AsyncClient) -> list[ProxyEndpoint]:
        endpoints: list[ProxyEndpoint] = []
        for var in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "ALL_PROXY"):
            val = os.environ.get(var, "").strip()
            if val:
                try:
                    endpoints.append(ProxyEndpoint.parse(val, source=f"env:{var}"))
                except ValueError:
                    continue
        return _dedupe(endpoints)


class FileProvider:
    """Loads proxies from a user-supplied text file (one per line, # comments allowed)."""

    name = "file"

    def __init__(self, path: Path) -> None:
        self.path = path

    async def fetch(self, client: httpx.AsyncClient) -> list[ProxyEndpoint]:
        if not self.path.exists():
            raise FileNotFoundError(f"Proxy file not found: {self.path}")
        endpoints: list[ProxyEndpoint] = []
        for line in self.path.read_text(encoding="utf-8").splitlines():
            cleaned = line.split("#", 1)[0].strip()
            if not cleaned:
                continue
            try:
                endpoints.append(ProxyEndpoint.parse(cleaned, source=f"file:{self.path.name}"))
            except ValueError:
                continue
        return _dedupe(endpoints)


class ProxyScrapeV4Provider:
    """Fetches free HTTP and/or SOCKS5 proxies from ProxyScrape API v4."""

    name = "proxyscrape"
    BASE_URL = "https://api.proxyscrape.com/v4/free-proxy-list/get"

    def __init__(
        self,
        *,
        protocols: tuple[str, ...] = ("http", "socks5"),
        timeout_ms: int = 5000,
    ) -> None:
        self.protocols = protocols
        self.timeout_ms = timeout_ms

    async def fetch(self, client: httpx.AsyncClient) -> list[ProxyEndpoint]:
        endpoints: list[ProxyEndpoint] = []
        for proto in self.protocols:
            resp = await client.get(
                self.BASE_URL,
                params={
                    "request": "display_proxies",
                    "proxy_format": "protocolipport",
                    "format": "text",
                    "protocol": proto,
                    "timeout": str(self.timeout_ms),
                },
            )
            resp.raise_for_status()
            for line in resp.text.splitlines():
                cleaned = line.strip()
                if not cleaned:
                    continue
                try:
                    endpoints.append(
                        ProxyEndpoint.parse(cleaned, default_scheme=proto, source=self.name)
                    )
                except ValueError:
                    continue
        return _dedupe(endpoints)


class GeoNodeProvider:
    """Fetches free proxies from GeoNode JSON API."""

    name = "geonode"
    BASE_URL = "https://proxylist.geonode.com/api/proxy-list"

    def __init__(self, *, limit: int = 100) -> None:
        self.limit = limit

    async def fetch(self, client: httpx.AsyncClient) -> list[ProxyEndpoint]:
        resp = await client.get(
            self.BASE_URL,
            params={
                "limit": str(self.limit),
                "page": "1",
                "sort_by": "lastChecked",
                "sort_type": "desc",
            },
        )
        resp.raise_for_status()
        payload = resp.json()
        endpoints: list[ProxyEndpoint] = []
        for item in payload.get("data", []):
            ip = item.get("ip")
            port = item.get("port")
            protocols = item.get("protocols") or []
            if not ip or not port:
                continue
            scheme = next((p for p in protocols if p in {"socks5", "http", "https"}), None)
            if not scheme:
                continue
            try:
                endpoints.append(
                    ProxyEndpoint.parse(f"{scheme}://{ip}:{port}", source=self.name)
                )
            except ValueError:
                continue
        return _dedupe(endpoints)
