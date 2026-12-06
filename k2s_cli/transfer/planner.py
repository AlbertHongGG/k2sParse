from __future__ import annotations

import re

from ..models import ChunkSpec

_SIZE_UNITS: dict[str, int] = {
    "": 1,
    "B": 1,
    "K": 1024,
    "KB": 1024,
    "KIB": 1024,
    "M": 1024**2,
    "MB": 1024**2,
    "MIB": 1024**2,
    "G": 1024**3,
    "GB": 1024**3,
    "GIB": 1024**3,
}

_SIZE_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*([a-zA-Z]{0,3})\s*$")


def parse_size(raw: str) -> int:
    match = _SIZE_RE.match(raw)
    if not match:
        raise ValueError(f"Invalid size specification: {raw!r}")
    num = float(match.group(1))
    unit = match.group(2).upper()
    if unit not in _SIZE_UNITS:
        raise ValueError(f"Unsupported size unit: {unit!r}")
    value = int(num * _SIZE_UNITS[unit])
    if value <= 0:
        raise ValueError("Size must be greater than zero")
    return value


def build_chunks(total_size: int, chunk_size: int) -> list[ChunkSpec]:
    """Split total_size into contiguous, non-overlapping integer byte ranges."""
    if total_size < 0:
        raise ValueError("total_size must be non-negative")
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    if total_size == 0:
        return []

    chunks: list[ChunkSpec] = []
    for index, start in enumerate(range(0, total_size, chunk_size)):
        end = min(total_size - 1, start + chunk_size - 1)
        chunks.append(ChunkSpec(index=index, start=start, end=end))
    return chunks
