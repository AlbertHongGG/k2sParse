from __future__ import annotations

import json
import time
from dataclasses import dataclass
from pathlib import Path

from ..models import ProxyEndpoint


@dataclass(frozen=True, slots=True)
class CachedProxyEntry:
    endpoint: ProxyEndpoint
    latency_ms: float | None = None


class ProxyCache:
    """JSON file cache with TTL for validated proxies."""

    def __init__(self, path: Path, *, ttl_sec: int = 1800) -> None:
        self.path = path
        self.ttl_sec = ttl_sec

    def load(self, *, ignore_ttl: bool = False) -> list[CachedProxyEntry]:
        if not self.path.exists():
            return []
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return []

        updated_at = float(data.get("updated_at", 0.0))
        if not ignore_ttl and (time.time() - updated_at) > self.ttl_sec:
            return []

        entries: list[CachedProxyEntry] = []
        for item in data.get("proxies", []):
            uri = item.get("uri")
            if not isinstance(uri, str):
                continue
            try:
                ep = ProxyEndpoint.parse(uri, source=str(item.get("source") or "cache"))
            except ValueError:
                continue
            latency = item.get("latency_ms")
            entries.append(
                CachedProxyEntry(
                    endpoint=ep,
                    latency_ms=float(latency) if isinstance(latency, (int, float)) else None,
                )
            )
        return entries

    def save(self, entries: list[CachedProxyEntry]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "updated_at": time.time(),
            "proxies": [
                {
                    "uri": entry.endpoint.uri,
                    "source": entry.endpoint.source,
                    "latency_ms": entry.latency_ms,
                }
                for entry in entries
                if not entry.endpoint.is_direct
            ],
        }
        tmp_path = self.path.with_suffix(".tmp")
        tmp_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        tmp_path.replace(self.path)
