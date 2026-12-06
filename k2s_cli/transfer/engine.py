from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Protocol

import httpx

from ..errors import DownloadCancelledError, RangeNotSupportedError, TransferError
from ..models import ChunkSpec, ProxyEndpoint
from ..proxy.pool import ProxyPool
from .planner import build_chunks
from .store import TransferStore

TransportFactory = Callable[[ProxyEndpoint], httpx.AsyncBaseTransport] | None


class ProgressReporter(Protocol):
    def on_start(self, total_bytes: int, chunks_total: int, resumed_bytes: int = 0) -> None: ...
    def on_advance(self, bytes_delta: int, chunks_done_delta: int = 0) -> None: ...
    def on_status(self, message: str) -> None: ...


class NullProgressReporter:
    def on_start(self, total_bytes: int, chunks_total: int, resumed_bytes: int = 0) -> None:
        pass

    def on_advance(self, bytes_delta: int, chunks_done_delta: int = 0) -> None:
        pass

    def on_status(self, message: str) -> None:
        pass


class _SingleStreamFallback(Exception):
    """Internal signal to switch from chunked Range mode to single-stream download."""


class DownloadEngine:
    """Async chunked/streaming downloader with Range fallback and ProxyPool support."""

    def __init__(
        self,
        *,
        user_agent: str = "k2s-cli/0.1",
        request_timeout_sec: float = 20.0,
        stall_timeout_sec: float = 25.0,
        max_chunk_retries: int = 5,
        reporter: ProgressReporter | None = None,
        transport_factory: TransportFactory = None,
    ) -> None:
        self.user_agent = user_agent
        self.request_timeout_sec = request_timeout_sec
        self.stall_timeout_sec = stall_timeout_sec
        self.max_chunk_retries = max_chunk_retries
        self.reporter = reporter or NullProgressReporter()
        self.transport_factory = transport_factory

    def _build_client(self, proxy: ProxyEndpoint) -> httpx.AsyncClient:
        kwargs: dict[str, object] = {
            "timeout": httpx.Timeout(self.request_timeout_sec, read=self.stall_timeout_sec),
            "headers": {"User-Agent": self.user_agent},
            "follow_redirects": True,
        }
        if self.transport_factory is not None:
            kwargs["transport"] = self.transport_factory(proxy)
        elif proxy.httpx_proxy is not None:
            kwargs["proxy"] = proxy.httpx_proxy
        return httpx.AsyncClient(**kwargs)  # type: ignore[arg-type]

    async def _probe_target(
        self,
        url: str,
        proxy: ProxyEndpoint,
    ) -> tuple[int, bool]:
        async with self._build_client(proxy) as client:
            head_resp = await client.head(url)
            if head_resp.status_code < 400:
                cl = head_resp.headers.get("Content-Length")
                accept = head_resp.headers.get("Accept-Ranges", "").lower() == "bytes"
                if cl is not None and int(cl) >= 0:
                    return int(cl), accept

            # Fallback probe via Range: bytes=0-0
            probe_resp = await client.get(url, headers={"Range": "bytes=0-0"})
            if probe_resp.status_code == 206:
                content_range = probe_resp.headers.get("Content-Range", "")
                if "/" in content_range:
                    total_str = content_range.rsplit("/", 1)[-1]
                    if total_str.isdigit():
                        return int(total_str), True
            cl = probe_resp.headers.get("Content-Length")
            if cl is not None and cl.isdigit():
                return int(cl), False

        raise TransferError("Unable to determine remote file size.")

    async def download(
        self,
        *,
        file_id: str,
        urls: Sequence[str],
        target_path: Path,
        proxy_pool: ProxyPool,
        concurrency: int = 8,
        chunk_size: int = 16 * 1024 * 1024,
        resume: bool = True,
        expected_size: int | None = None,
        md5: str | None = None,
    ) -> Path:
        if not urls:
            raise TransferError("No download URLs provided.")

        async with proxy_pool.acquire() as probe_lease:
            try:
                total_size, accept_ranges = await self._probe_target(urls[0], probe_lease.endpoint)
                probe_lease.mark_success()
            except Exception:
                probe_lease.mark_failure()
                if expected_size is None:
                    raise
                total_size, accept_ranges = expected_size, True

        if expected_size is not None and total_size == 0:
            total_size = expected_size

        store = TransferStore(target_path)

        try:
            if accept_ranges and total_size > 0 and concurrency > 1:
                try:
                    await self._download_chunked(
                        file_id=file_id,
                        urls=urls,
                        store=store,
                        proxy_pool=proxy_pool,
                        total_size=total_size,
                        chunk_size=chunk_size,
                        concurrency=concurrency,
                        resume=resume,
                        md5=md5,
                    )
                    return store.finalize()
                except _SingleStreamFallback:
                    self.reporter.on_status(
                        "Server rejected Range requests; falling back to single-stream download."
                    )

            await self._download_single_stream(
                file_id=file_id,
                url=urls[0],
                store=store,
                proxy_pool=proxy_pool,
                total_size=total_size,
                chunk_size=chunk_size,
                md5=md5,
            )
            return store.finalize()
        except asyncio.CancelledError as exc:
            raise DownloadCancelledError("Download cancelled by user.") from exc

    async def _download_chunked(
        self,
        *,
        file_id: str,
        urls: Sequence[str],
        store: TransferStore,
        proxy_pool: ProxyPool,
        total_size: int,
        chunk_size: int,
        concurrency: int,
        resume: bool,
        md5: str | None,
    ) -> None:
        chunks = build_chunks(total_size, chunk_size)
        meta = store.init_or_load(
            file_id=file_id,
            total_size=total_size,
            chunk_size=chunk_size,
            accept_ranges=True,
            resume=resume,
            md5=md5,
        )
        done_set = set(meta.completed_chunks)
        resumed_bytes = sum(c.size for c in chunks if c.index in done_set)
        pending = [c for c in chunks if c.index not in done_set]

        self.reporter.on_start(total_size, len(chunks), resumed_bytes=resumed_bytes)
        if not pending:
            return

        queue: asyncio.Queue[ChunkSpec] = asyncio.Queue()
        for chunk in pending:
            queue.put_nowait(chunk)

        async def worker(worker_id: int) -> None:
            while True:
                try:
                    chunk = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return

                url = urls[worker_id % len(urls)]
                try:
                    await self._fetch_chunk_with_retries(chunk, url, store, proxy_pool)
                finally:
                    queue.task_done()

        worker_count = min(max(1, concurrency), len(pending))
        tasks = [asyncio.create_task(worker(i)) for i in range(worker_count)]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            for t in tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise

    async def _fetch_chunk_with_retries(
        self,
        chunk: ChunkSpec,
        url: str,
        store: TransferStore,
        proxy_pool: ProxyPool,
    ) -> None:
        last_exc: Exception | None = None
        for attempt in range(1, self.max_chunk_retries + 1):
            async with proxy_pool.acquire() as lease:
                started = time.monotonic()
                bytes_written_this_attempt = 0
                try:
                    async with (
                        self._build_client(lease.endpoint) as client,
                        client.stream(
                            "GET",
                            url,
                            headers={"Range": chunk.range_header},
                        ) as resp,
                    ):
                        if resp.status_code == 200:
                            raise _SingleStreamFallback()
                        if resp.status_code == 416:
                            raise RangeNotSupportedError("HTTP 416 Range Not Satisfiable")
                        if resp.status_code >= 400:
                            raise TransferError(f"HTTP {resp.status_code} for chunk {chunk.index}")

                        offset = chunk.start
                        buf = bytearray()
                        async for piece in resp.aiter_bytes(64 * 1024):
                            buf.extend(piece)
                            if len(buf) >= 256 * 1024:
                                data = bytes(buf)
                                await store.write_at(offset, data)
                                offset += len(data)
                                bytes_written_this_attempt += len(data)
                                self.reporter.on_advance(len(data))
                                buf.clear()

                        if buf:
                            data = bytes(buf)
                            await store.write_at(offset, data)
                            bytes_written_this_attempt += len(data)
                            self.reporter.on_advance(len(data))

                    if bytes_written_this_attempt != chunk.size:
                        raise TransferError(
                            f"Chunk {chunk.index} incomplete: "
                            f"got {bytes_written_this_attempt}/{chunk.size} bytes"
                        )

                    await store.mark_chunk_done(chunk.index)
                    self.reporter.on_advance(0, chunks_done_delta=1)
                    lease.mark_success((time.monotonic() - started) * 1000.0)
                    return
                except _SingleStreamFallback:
                    lease.mark_success()
                    raise
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if bytes_written_this_attempt:
                        self.reporter.on_advance(-bytes_written_this_attempt)
                    lease.mark_failure()
                    last_exc = exc
                    if attempt < self.max_chunk_retries:
                        await asyncio.sleep(min(2.0 * attempt, 5.0))

        raise TransferError(
            f"Chunk {chunk.index} failed after {self.max_chunk_retries} attempts: {last_exc}"
        ) from last_exc

    async def _download_single_stream(
        self,
        *,
        file_id: str,
        url: str,
        store: TransferStore,
        proxy_pool: ProxyPool,
        total_size: int,
        chunk_size: int,
        md5: str | None,
    ) -> None:
        store.init_or_load(
            file_id=file_id,
            total_size=total_size,
            chunk_size=chunk_size,
            accept_ranges=False,
            resume=False,
            md5=md5,
        )
        self.reporter.on_start(total_size, 1, resumed_bytes=0)

        async with proxy_pool.acquire() as lease:
            try:
                async with (
                    self._build_client(lease.endpoint) as client,
                    client.stream("GET", url) as resp,
                ):
                    resp.raise_for_status()
                    offset = 0
                    async for piece in resp.aiter_bytes(64 * 1024):
                        await store.write_at(offset, piece)
                        offset += len(piece)
                        self.reporter.on_advance(len(piece))
                self.reporter.on_advance(0, chunks_done_delta=1)
                lease.mark_success()
            except Exception as exc:
                lease.mark_failure()
                raise TransferError(f"Single-stream download failed: {exc}") from exc
