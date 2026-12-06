from __future__ import annotations

from collections.abc import Iterable

import httpx

from ..base import BaseProxySource


class MonosansSource(BaseProxySource):
    name = "monosans"
    description = "Monosans continuously checked SOCKS5 & HTTP proxy list"

    URLS = (
        ("socks5", "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks5.txt"),
        ("http", "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt"),
    )

    def __init__(self, *, limit_per_protocol: int = 300) -> None:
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
