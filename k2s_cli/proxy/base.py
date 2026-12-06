from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable, Sequence
from typing import ClassVar, Protocol

import httpx

from ..models import HealthResult, ProxyEndpoint


class BaseProxySource(ABC):
    """Unified contract for all drop-in proxy sources under proxy/sources/."""

    name: ClassVar[str]
    description: ClassVar[str]

    async def fetch(self, client: httpx.AsyncClient) -> list[ProxyEndpoint]:
        """Template method: fetch raw items, normalize, filter invalid, and deduplicate."""
        raw_items = await self._fetch_raw(client)
        return self._normalize_and_dedupe(raw_items)

    @abstractmethod
    async def _fetch_raw(
        self,
        client: httpx.AsyncClient,
    ) -> Iterable[str | ProxyEndpoint]:
        """Fetch raw proxy strings or ProxyEndpoint objects from the upstream source."""

    def default_scheme(self) -> str:
        return "http"

    def _normalize_and_dedupe(
        self,
        items: Iterable[str | ProxyEndpoint],
    ) -> list[ProxyEndpoint]:
        seen: set[str] = set()
        result: list[ProxyEndpoint] = []
        scheme = self.default_scheme()

        for item in items:
            if isinstance(item, ProxyEndpoint):
                ep = item
            else:
                text = item.strip()
                if not text:
                    continue
                try:
                    ep = ProxyEndpoint.parse(text, default_scheme=scheme, source=self.name)
                except ValueError:
                    continue

            if ep.uri not in seen:
                seen.add(ep.uri)
                result.append(ep)

        return result


CheckProgressCallback = Callable[[int, int, int], None]


class ProxyChecker(Protocol):
    """Health checker that validates proxy endpoints against a target."""

    async def check_many(
        self,
        endpoints: Sequence[ProxyEndpoint],
        *,
        concurrency: int = 50,
        target_healthy: int | None = None,
        on_progress: CheckProgressCallback | None = None,
    ) -> list[HealthResult]: ...
