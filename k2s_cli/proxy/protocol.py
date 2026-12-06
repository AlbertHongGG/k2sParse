from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol

import httpx

from ..models import HealthResult, ProxyEndpoint


class ProxyProvider(Protocol):
    """Source that yields candidate proxy endpoints."""

    name: str

    async def fetch(self, client: httpx.AsyncClient) -> list[ProxyEndpoint]: ...


class ProxyChecker(Protocol):
    """Health checker that validates proxy endpoints against a target."""

    async def check_many(
        self,
        endpoints: Sequence[ProxyEndpoint],
        *,
        concurrency: int = 50,
    ) -> list[HealthResult]: ...
