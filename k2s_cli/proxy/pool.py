from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Iterable
from dataclasses import dataclass

from ..errors import NoWorkingProxyError
from ..models import DIRECT, ProxyEndpoint

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class _SlotState:
    endpoint: ProxyEndpoint
    in_flight: int = 0
    connect_latency_ms: float = 200.0
    ema_throughput_bps: float = 0.0
    success_count: int = 0
    fail_count: int = 0
    cooldown_until: float = 0.0

    def is_available(self, now: float) -> bool:
        return now >= self.cooldown_until

    def has_capacity(self, max_in_flight: int) -> bool:
        return self.endpoint.is_direct or max_in_flight <= 0 or self.in_flight < max_in_flight

    def score(self) -> tuple[int, int, float, float, int]:
        has_throughput = 0 if self.ema_throughput_bps > 0 else 1
        return (
            self.in_flight,
            has_throughput,
            -self.ema_throughput_bps,
            self.connect_latency_ms,
            self.fail_count,
        )


class ProxyLease:
    """Context manager lease for a single proxy slot inside ProxyPool."""

    def __init__(self, pool: ProxyPool, state: _SlotState) -> None:
        self._pool = pool
        self._state = state
        self._reported = False

    @property
    def endpoint(self) -> ProxyEndpoint:
        return self._state.endpoint

    def mark_success(
        self,
        *,
        throughput_bps: float | None = None,
        connect_latency_ms: float | None = None,
    ) -> None:
        self._reported = True
        self._state.fail_count = 0
        self._state.success_count += 1
        self._state.cooldown_until = 0.0
        if connect_latency_ms is not None and connect_latency_ms >= 0:
            self._state.connect_latency_ms = (
                0.7 * self._state.connect_latency_ms + 0.3 * connect_latency_ms
            )
        if throughput_bps is not None and throughput_bps > 0:
            if self._state.ema_throughput_bps <= 0:
                self._state.ema_throughput_bps = throughput_bps
            else:
                self._state.ema_throughput_bps = (
                    0.6 * self._state.ema_throughput_bps + 0.4 * throughput_bps
                )
        logger.debug(
            "Proxy success: %s (throughput=%.1f KB/s, lat=%.0f ms)",
            self._state.endpoint.label,
            self._state.ema_throughput_bps / 1024.0,
            self._state.connect_latency_ms,
        )

    def mark_failure(self, *, cooldown_sec: float | None = None) -> None:
        self._reported = True
        self._state.fail_count += 1
        wait = (
            cooldown_sec
            if cooldown_sec is not None
            else min(300.0, 5.0 * (2 ** min(self._state.fail_count - 1, 5)))
        )
        self._state.cooldown_until = time.monotonic() + wait
        logger.debug(
            "Proxy failure: %s (fails=%d, cooldown=%.1fs)",
            self._state.endpoint.label,
            self._state.fail_count,
            wait,
        )

    async def __aenter__(self) -> ProxyLease:
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        if exc_type is not None and not self._reported:
            self.mark_failure()
        await self._pool._release(self._state)


class ProxyPool:
    """Async-safe proxy scheduler with throughput ranking and per-proxy concurrency cap."""

    def __init__(
        self,
        endpoints: Iterable[ProxyEndpoint],
        *,
        include_direct: bool = True,
        initial_latencies: dict[str, float] | None = None,
        max_in_flight_per_proxy: int = 2,
    ) -> None:
        seen: set[str] = set()
        slots: list[_SlotState] = []
        lat_map = initial_latencies or {}

        if include_direct:
            seen.add(DIRECT.uri)
            slots.append(
                _SlotState(endpoint=DIRECT, connect_latency_ms=lat_map.get(DIRECT.uri, 50.0))
            )

        for ep in endpoints:
            if ep.uri not in seen:
                seen.add(ep.uri)
                slots.append(
                    _SlotState(
                        endpoint=ep,
                        connect_latency_ms=lat_map.get(ep.uri, 200.0),
                    )
                )

        if not slots:
            raise NoWorkingProxyError("ProxyPool initialized with zero endpoints.")

        self._slots = slots
        self.max_in_flight_per_proxy = max_in_flight_per_proxy
        self._cond = asyncio.Condition()

    def __len__(self) -> int:
        return len(self._slots)

    def available_count(self) -> int:
        now = time.monotonic()
        return sum(1 for s in self._slots if s.is_available(now))

    def effective_capacity(self) -> int | None:
        """Return max concurrent proxy slots, or None if unbounded (e.g. DIRECT present)."""
        if self.max_in_flight_per_proxy <= 0 or any(s.endpoint.is_direct for s in self._slots):
            return None
        return max(1, len(self._slots) * self.max_in_flight_per_proxy)

    def snapshot(self) -> list[dict[str, object]]:
        now = time.monotonic()
        return [
            {
                "label": s.endpoint.label,
                "uri": s.endpoint.uri,
                "in_flight": s.in_flight,
                "connect_latency_ms": round(s.connect_latency_ms, 1),
                "throughput_kbps": round(s.ema_throughput_bps / 1024.0, 1),
                "fail_count": s.fail_count,
                "cooldown_remaining_sec": max(0.0, round(s.cooldown_until - now, 1)),
            }
            for s in self._slots
        ]

    @contextlib.asynccontextmanager
    async def acquire(
        self,
        *,
        wait_timeout: float = 10.0,
        exclude_uris: set[str] | None = None,
    ):
        deadline = time.monotonic() + wait_timeout
        excluded = exclude_uris or set()
        chosen: _SlotState | None = None

        async with self._cond:
            while True:
                eligible = [s for s in self._slots if s.endpoint.uri not in excluded]
                if not eligible:
                    raise NoWorkingProxyError("No untried proxies remaining.")

                now = time.monotonic()
                candidates = [
                    s
                    for s in eligible
                    if s.is_available(now) and s.has_capacity(self.max_in_flight_per_proxy)
                ]
                if candidates:
                    chosen = min(candidates, key=lambda s: s.score())
                    chosen.in_flight += 1
                    logger.debug(
                        "Acquired %s (in_flight=%d, candidates=%d/%d)",
                        chosen.endpoint.label,
                        chosen.in_flight,
                        len(candidates),
                        len(eligible),
                    )
                    break

                remaining = deadline - now
                if remaining <= 0:
                    raise NoWorkingProxyError("All proxies are busy or in cooldown.")

                cooling = [s.cooldown_until - now for s in eligible if not s.is_available(now)]
                next_wake = min(cooling) if cooling else 0.25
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
