from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Iterable
from dataclasses import dataclass

from ..errors import NoWorkingProxyError
from ..models import DIRECT, ProxyEndpoint


@dataclass(slots=True)
class _SlotState:
    endpoint: ProxyEndpoint
    in_flight: int = 0
    ema_latency_ms: float = 200.0
    fail_count: int = 0
    cooldown_until: float = 0.0

    def is_available(self, now: float) -> bool:
        return now >= self.cooldown_until

    def score(self) -> tuple[int, float, int]:
        return (self.in_flight, self.ema_latency_ms, self.fail_count)


class ProxyLease:
    """Context manager lease for a single proxy slot inside ProxyPool."""

    def __init__(self, pool: ProxyPool, state: _SlotState) -> None:
        self._pool = pool
        self._state = state
        self._reported = False

    @property
    def endpoint(self) -> ProxyEndpoint:
        return self._state.endpoint

    def mark_success(self, latency_ms: float | None = None) -> None:
        self._reported = True
        self._state.fail_count = 0
        self._state.cooldown_until = 0.0
        if latency_ms is not None and latency_ms >= 0:
            self._state.ema_latency_ms = 0.7 * self._state.ema_latency_ms + 0.3 * latency_ms

    def mark_failure(self, *, cooldown_sec: float | None = None) -> None:
        self._reported = True
        self._state.fail_count += 1
        wait = (
            cooldown_sec
            if cooldown_sec is not None
            else min(300.0, 5.0 * (2 ** min(self._state.fail_count - 1, 5)))
        )
        self._state.cooldown_until = time.monotonic() + wait

    async def __aenter__(self) -> ProxyLease:
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        if exc_type is not None and not self._reported:
            self.mark_failure()
        await self._pool._release(self._state)


class ProxyPool:
    """Async-safe proxy scheduler with latency ranking and exponential backoff cooldown."""

    def __init__(
        self,
        endpoints: Iterable[ProxyEndpoint],
        *,
        include_direct: bool = True,
        initial_latencies: dict[str, float] | None = None,
    ) -> None:
        seen: set[str] = set()
        slots: list[_SlotState] = []
        lat_map = initial_latencies or {}

        if include_direct:
            seen.add(DIRECT.uri)
            slots.append(_SlotState(endpoint=DIRECT, ema_latency_ms=lat_map.get(DIRECT.uri, 50.0)))

        for ep in endpoints:
            if ep.uri not in seen:
                seen.add(ep.uri)
                slots.append(
                    _SlotState(
                        endpoint=ep,
                        ema_latency_ms=lat_map.get(ep.uri, 200.0),
                    )
                )

        if not slots:
            raise NoWorkingProxyError("ProxyPool initialized with zero endpoints.")

        self._slots = slots
        self._cond = asyncio.Condition()

    def __len__(self) -> int:
        return len(self._slots)

    def available_count(self) -> int:
        now = time.monotonic()
        return sum(1 for s in self._slots if s.is_available(now))

    def snapshot(self) -> list[dict[str, object]]:
        now = time.monotonic()
        return [
            {
                "label": s.endpoint.label,
                "uri": s.endpoint.uri,
                "in_flight": s.in_flight,
                "latency_ms": round(s.ema_latency_ms, 1),
                "fail_count": s.fail_count,
                "cooldown_remaining_sec": max(0.0, round(s.cooldown_until - now, 1)),
            }
            for s in self._slots
        ]

    @contextlib.asynccontextmanager
    async def acquire(self, *, wait_timeout: float = 10.0):
        deadline = time.monotonic() + wait_timeout
        chosen: _SlotState | None = None
        async with self._cond:
            while True:
                now = time.monotonic()
                candidates = [s for s in self._slots if s.is_available(now)]
                if candidates:
                    chosen = min(candidates, key=lambda s: s.score())
                    chosen.in_flight += 1
                    break

                remaining = deadline - now
                if remaining <= 0:
                    raise NoWorkingProxyError("All proxies are currently in cooldown.")

                next_wake = min(s.cooldown_until for s in self._slots) - now
                sleep_for = max(0.01, min(remaining, next_wake))
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._cond.wait(), timeout=sleep_for)

        lease = ProxyLease(self, chosen)
        try:
            yield lease
        except BaseException:
            if not lease._reported:
                lease.mark_failure()
            raise
        finally:
            await self._release(chosen)

    async def _release(self, state: _SlotState) -> None:
        async with self._cond:
            state.in_flight = max(0, state.in_flight - 1)
            self._cond.notify_all()
