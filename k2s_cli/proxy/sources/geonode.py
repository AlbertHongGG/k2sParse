from __future__ import annotations

from collections.abc import Iterable

import httpx

from ..base import BaseProxySource


class GeoNodeSource(BaseProxySource):
    name = "geonode"
    description = "GeoNode public proxy list JSON API"
    BASE_URL = "https://proxylist.geonode.com/api/proxy-list"

    def __init__(self, *, limit: int = 100) -> None:
        self.limit = limit

    async def _fetch_raw(self, client: httpx.AsyncClient) -> Iterable[str]:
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
        lines: list[str] = []
        for item in payload.get("data", []):
            ip = item.get("ip")
            port = item.get("port")
            protocols = item.get("protocols") or []
            if not ip or not port:
                continue
            scheme = next((p for p in protocols if p in {"socks5", "http", "https"}), None)
            if scheme:
                lines.append(f"{scheme}://{ip}:{port}")
        return lines
