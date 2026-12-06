from __future__ import annotations

from collections.abc import Iterable

import httpx

from ..base import BaseProxySource


class ProxyScrapeV4Source(BaseProxySource):
    name = "proxyscrape"
    description = "ProxyScrape v4 free HTTP & SOCKS5 proxy list"
    BASE_URL = "https://api.proxyscrape.com/v4/free-proxy-list/get"

    def __init__(
        self,
        *,
        protocols: tuple[str, ...] = ("http", "socks5"),
        timeout_ms: int = 5000,
    ) -> None:
        self.protocols = protocols
        self.timeout_ms = timeout_ms

    async def _fetch_raw(self, client: httpx.AsyncClient) -> Iterable[str]:
        lines: list[str] = []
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
                if cleaned:
                    lines.append(cleaned if "://" in cleaned else f"{proto}://{cleaned}")
        return lines
