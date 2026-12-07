from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import BinaryIO

from ..models import TransferMeta


class TransferStore:
    """Manages a persistent random-offset .part file handle and atomic .meta.json resume state."""

    def __init__(self, target_path: Path) -> None:
        self.target_path = target_path
        self.part_path = target_path.with_name(f"{target_path.name}.part")
        self.meta_path = target_path.with_name(f"{target_path.name}.k2s.meta.json")
        self._io_lock = asyncio.Lock()
        self._meta: TransferMeta | None = None
        self._handle: BinaryIO | None = None

    def __enter__(self) -> TransferStore:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def close(self) -> None:
        if self._handle is not None:
            try:
                self._handle.flush()
            finally:
                self._handle.close()
                self._handle = None

    def init_or_load(
        self,
        *,
        file_id: str,
        total_size: int,
        chunk_size: int,
        accept_ranges: bool,
        resume: bool = True,
        md5: str | None = None,
    ) -> TransferMeta:
        self.close()
        self.target_path.parent.mkdir(parents=True, exist_ok=True)

        if resume and self.part_path.exists() and self.meta_path.exists():
            try:
                raw = json.loads(self.meta_path.read_text(encoding="utf-8"))
                if (
                    raw.get("file_id") == file_id
                    and int(raw.get("total_size", -1)) == total_size
                    and int(raw.get("chunk_size", -1)) == chunk_size
                    and bool(raw.get("accept_ranges")) == accept_ranges
                ):
                    self._meta = TransferMeta(
                        file_id=file_id,
                        filename=self.target_path.name,
                        total_size=total_size,
                        chunk_size=chunk_size,
                        accept_ranges=accept_ranges,
                        completed_chunks=[int(x) for x in raw.get("completed_chunks", [])],
                        md5=md5 or raw.get("md5"),
                    )
                    self._handle = self.part_path.open("r+b")
                    return self._meta
            except (OSError, ValueError, TypeError):
                pass

        with self.part_path.open("wb") as handle:
            if total_size > 0:
                handle.truncate(total_size)

        self._handle = self.part_path.open("r+b")
        self._meta = TransferMeta(
            file_id=file_id,
            filename=self.target_path.name,
            total_size=total_size,
            chunk_size=chunk_size,
            accept_ranges=accept_ranges,
            completed_chunks=[],
            md5=md5,
        )
        self._save_meta_sync()
        return self._meta

    async def write_at(self, offset: int, data: bytes) -> None:
        if not data:
            return
        async with self._io_lock:
            if self._handle is None:
                self._handle = self.part_path.open("r+b")
            self._handle.seek(offset)
            self._handle.write(data)

    async def mark_chunk_done(self, chunk_index: int) -> None:
        if self._meta is None:
            return
        async with self._io_lock:
            if self._handle is not None:
                self._handle.flush()
            if chunk_index not in self._meta.completed_chunks:
                self._meta.completed_chunks.append(chunk_index)
                self._meta.completed_chunks.sort()
                self._save_meta_sync()

    def _save_meta_sync(self) -> None:
        if self._meta is None:
            return
        payload = {
            "file_id": self._meta.file_id,
            "filename": self._meta.filename,
            "total_size": self._meta.total_size,
            "chunk_size": self._meta.chunk_size,
            "accept_ranges": self._meta.accept_ranges,
            "completed_chunks": self._meta.completed_chunks,
            "md5": self._meta.md5,
        }
        tmp = self.meta_path.with_name(f"{self.meta_path.name}.tmp")
        tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        tmp.replace(self.meta_path)

    def finalize(self) -> Path:
        self.close()
        if self.target_path.exists():
            self.target_path.unlink()
        self.part_path.replace(self.target_path)
        if self.meta_path.exists():
            self.meta_path.unlink()
        return self.target_path
