from __future__ import annotations

from collections.abc import Iterable

import httpx

from ..base import BaseProxySource


class ProxiflySource(BaseProxySource):
    name = "proxifly"
    description = "Proxifly curated SOCKS5 & HTTP proxy list (via jsDelivr CDN)"

    URLS = (
        (
            "socks5",
            "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/socks5/data.txt",
        ),
        (
            "http",
            "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/http/data.txt",
        ),
    )

    def __init__(self, *, limit_per_protocol: int = 400) -> None:
        self.limit_per_protocol = limit_per_protocol

    async def _fetch_raw(self, client: httpx.AsyncClient) -> Iterable[str]:
        lines: list[str] = []
        for proto, url in self.URLS:
            resp = await client.get(url)
            resp.raise_for_status()
            count = 0
            for raw in resp.text.splitlines():
                cleaned = raw.strip()
                if not cleaned:
                    continue
                lines.append(cleaned if "://" in cleaned else f"{proto}://{cleaned}")
                count += 1
                if count >= self.limit_per_protocol:
                    break
        return lines
