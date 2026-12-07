from __future__ import annotations

import time


class SpeedMonitor:
    """Tracks real received bytes independent of disk write buffering."""

    def __init__(self, *, min_speed_bps: int, grace_sec: float) -> None:
        self.min_speed_bps = min_speed_bps
        self.grace_sec = grace_sec
        self._started: float = 0.0
        self._last_sample: float = 0.0
        self._bytes: int = 0

    def start(self) -> None:
        now = time.monotonic()
        self._started = now
        self._last_sample = now

    def record(self, n_bytes: int) -> None:
        self._bytes += n_bytes

    @property
    def total_bytes(self) -> int:
        return self._bytes

    def elapsed(self) -> float:
        if self._started <= 0.0:
            return 0.0
        return max(0.001, time.monotonic() - self._started)

    def average_bps(self) -> float:
        return self._bytes / self.elapsed()

    def sample_if_due(self, interval_sec: float = 2.0) -> float | None:
        now = time.monotonic()
        if self._started <= 0.0 or (now - self._last_sample) < interval_sec:
            return None
        self._last_sample = now
        return self.average_bps()

    def is_too_slow(self) -> bool:
        return (
            self.min_speed_bps > 0
            and self.elapsed() >= self.grace_sec
            and self.average_bps() < self.min_speed_bps
        )
