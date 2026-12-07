from __future__ import annotations

from typing import Protocol


class ProgressReporter(Protocol):
    def on_start(
        self,
        total_bytes: int,
        chunks_total: int,
        resumed_bytes: int = 0,
        resumed_chunks: int = 0,
    ) -> None: ...
    def on_advance(self, bytes_delta: int, chunks_done_delta: int = 0) -> None: ...
    def on_status(self, message: str) -> None: ...
    def on_live_status(self, message: str) -> None: ...
    def on_chunk_start(
        self,
        chunk_index: int,
        total_bytes: int,
        proxy_label: str,
        resumed_bytes: int = 0,
    ) -> None: ...
    def on_chunk_advance(self, chunk_index: int, bytes_delta: int) -> None: ...
    def on_chunk_finish(self, chunk_index: int, ok: bool) -> None: ...


class NullProgressReporter:
    def on_start(
        self,
        total_bytes: int,
        chunks_total: int,
        resumed_bytes: int = 0,
        resumed_chunks: int = 0,
    ) -> None:
        pass

    def on_advance(self, bytes_delta: int, chunks_done_delta: int = 0) -> None:
        pass

    def on_status(self, message: str) -> None:
        pass

    def on_live_status(self, message: str) -> None:
        pass

    def on_chunk_start(
        self,
        chunk_index: int,
        total_bytes: int,
        proxy_label: str,
        resumed_bytes: int = 0,
    ) -> None:
        pass

    def on_chunk_advance(self, chunk_index: int, bytes_delta: int) -> None:
        pass

    def on_chunk_finish(self, chunk_index: int, ok: bool) -> None:
        pass
