from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Sequence
from dataclasses import dataclass

from ..errors import TransferError

logger = logging.getLogger(__name__)


class UrlPoolBusyError(TransferError):
    """Raised when all download URLs are currently in use or in conflict cooldown."""


@dataclass(slots=True)
class _UrlSlot:
    index: int
    url: str
    in_use: bool = False
    cooldown_until: float = 0.0
    conflict_count: int = 0

    def is_available(self, now: float) -> bool:
        return not self.in_use and now >= self.cooldown_until


class UrlLease:
    """Exclusive single-connection lease for one temporary download URL."""

    def __init__(self, pool: UrlPool, slot: _UrlSlot) -> None:
        self._pool = pool
        self._slot = slot

    @property
    def index(self) -> int:
        return self._slot.index

    @property
    def url(self) -> str:
        return self._slot.url

    def mark_success(self) -> None:
        self._slot.conflict_count = 0
        self._slot.cooldown_until = 0.0

    def mark_conflict(self, *, cooldown_sec: float | None = None) -> None:
        self._slot.conflict_count += 1
        wait = (
            cooldown_sec
            if cooldown_sec is not None
            else min(30.0, 5.0 * (2 ** min(self._slot.conflict_count - 1, 2)))
        )
        self._slot.cooldown_until = time.monotonic() + wait
        logger.debug(
            "URL #%d conflict cooldown (conflicts=%d, wait=%.1fs)",
            self._slot.index,
            self._slot.conflict_count,
            wait,
        )


class UrlPool:
    """Ensures each temporary download URL is used by at most one active connection."""

    def __init__(self, urls: Sequence[str]) -> None:
        if not urls:
            raise TransferError("UrlPool initialized with zero URLs.")
        self._slots = [_UrlSlot(index=i, url=u) for i, u in enumerate(urls)]
        self._cond = asyncio.Condition()

    def __len__(self) -> int:
        return len(self._slots)

    @contextlib.asynccontextmanager
    async def acquire(self, *, wait_timeout: float = 10.0):
        deadline = time.monotonic() + wait_timeout
        chosen: _UrlSlot | None = None

        async with self._cond:
            while True:
                now = time.monotonic()
                candidates = [s for s in self._slots if s.is_available(now)]
                if candidates:
                    chosen = min(candidates, key=lambda s: (s.conflict_count, s.index))
                    chosen.in_use = True
                    break

                remaining = deadline - now
                if remaining <= 0:
                    raise UrlPoolBusyError("All download URLs are currently busy or in cooldown.")

                cooling = [
                    s.cooldown_until - now
                    for s in self._slots
                    if not s.in_use and now < s.cooldown_until
                ]
                next_wake = min(cooling) if cooling else 0.25
                sleep_for = max(0.01, min(remaining, next_wake))
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._cond.wait(), timeout=sleep_for)

        lease = UrlLease(self, chosen)
        try:
            yield lease
        finally:
            async with self._cond:
                chosen.in_use = False
                self._cond.notify_all()
