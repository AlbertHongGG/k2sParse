from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

import httpx

from ..errors import DownloadCancelledError, RangeNotSupportedError, TransferError
from ..models import ChunkSpec, ProxyEndpoint
from ..proxy.pool import ProxyPool
from .planner import build_chunks
from .probe import RemoteProbe
from .store import TransferStore

logger = logging.getLogger(__name__)

TransportFactory = Callable[[ProxyEndpoint], httpx.AsyncBaseTransport] | None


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


class _SingleStreamFallback(Exception):
    """Internal signal to switch from chunked Range mode to single-stream download."""


class _SlowProxyError(TransferError):
    """Raised when a proxy falls below min_speed_bps after the grace window."""


@dataclass(slots=True)
class _ChunkWork:
    spec: ChunkSpec
    written: int = 0
    failures: int = 0

    @property
    def remaining(self) -> int:
        return self.spec.size - self.written

    @property
    def current_range_header(self) -> str:
        return f"bytes={self.spec.start + self.written}-{self.spec.end}"


class DownloadEngine:
    """Work-stealing async downloader with sub-chunk resume and slow-proxy eviction."""

    def __init__(
        self,
        *,
        user_agent: str = "k2s-cli/0.1",
        request_timeout_sec: float = 20.0,
        stall_timeout_sec: float = 25.0,
        min_speed_bps: int = 15 * 1024,
        speed_grace_sec: float = 6.0,
        max_chunk_retries: int = 20,
        reporter: ProgressReporter | None = None,
        transport_factory: TransportFactory = None,
    ) -> None:
        self.user_agent = user_agent
        self.request_timeout_sec = request_timeout_sec
        self.stall_timeout_sec = stall_timeout_sec
        self.min_speed_bps = min_speed_bps
        self.speed_grace_sec = speed_grace_sec
        self.max_chunk_retries = max_chunk_retries
        self.reporter = reporter or NullProgressReporter()
        self.transport_factory = transport_factory
        self._probe = RemoteProbe(
            user_agent=user_agent,
            timeout_sec=request_timeout_sec,
            transport_factory=transport_factory,
        )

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

    async def download(
        self,
        *,
        file_id: str,
        urls: Sequence[str],
        target_path: Path,
        proxy_pool: ProxyPool,
        concurrency: int = 8,
        chunk_size: int = 4 * 1024 * 1024,
        resume: bool = True,
        expected_size: int | None = None,
        md5: str | None = None,
    ) -> Path:
        if not urls:
            raise TransferError("No download URLs provided.")

        async with proxy_pool.acquire() as probe_lease:
            try:
                probe_res = await self._probe.inspect(urls[0], probe_lease.endpoint)
                total_size = probe_res.total_size
                accept_ranges = probe_res.accept_ranges
                probe_lease.mark_success()
                logger.debug(
                    "RemoteProbe ok via %s: total_size=%d, accept_ranges=%s",
                    probe_lease.endpoint.label,
                    total_size,
                    accept_ranges,
                )
            except Exception as exc:
                logger.debug(
                    "RemoteProbe failed via %s (%s: %s); expected_size=%s",
                    probe_lease.endpoint.label,
                    type(exc).__name__,
                    exc,
                    expected_size,
                )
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
        pending = [_ChunkWork(spec=c) for c in chunks if c.index not in done_set]

        self.reporter.on_start(
            total_size,
            len(chunks),
            resumed_bytes=resumed_bytes,
            resumed_chunks=len(done_set),
        )
        if not pending:
            return

        worker_count = min(max(1, concurrency), len(pending))
        queue: asyncio.Queue[_ChunkWork | None] = asyncio.Queue()
        for work in pending:
            queue.put_nowait(work)

        remaining_chunks = len(pending)

        async def worker(worker_id: int) -> None:
            nonlocal remaining_chunks
            while True:
                work = await queue.get()
                if work is None:
                    return

                url = urls[worker_id % len(urls)]
                url_idx = worker_id % len(urls)
                try:
                    done = await self._attempt_chunk(work, url, url_idx, store, proxy_pool)
                except _SingleStreamFallback:
                    raise
                except Exception as exc:
                    work.failures += 1
                    detail = f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
                    logger.debug(
                        "Chunk %d failed (attempt %d/%d, written=%d/%d): %s",
                        work.spec.index,
                        work.failures,
                        self.max_chunk_retries,
                        work.written,
                        work.spec.size,
                        detail,
                    )
                    if work.failures >= self.max_chunk_retries:
                        raise TransferError(
                            f"Chunk {work.spec.index} failed after {work.failures} attempts: "
                            f"{detail}"
                        ) from exc
                    queue.put_nowait(work)
                    continue

                if done:
                    remaining_chunks -= 1
                    if remaining_chunks == 0:
                        for _ in range(worker_count):
                            queue.put_nowait(None)

        tasks = [asyncio.create_task(worker(i)) for i in range(worker_count)]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            for t in tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise

    async def _attempt_chunk(
        self,
        work: _ChunkWork,
        url: str,
        url_idx: int,
        store: TransferStore,
        proxy_pool: ProxyPool,
    ) -> bool:
        async with proxy_pool.acquire() as lease:
            started = time.monotonic()
            bytes_this_attempt = 0
            chunk_idx = work.spec.index
            logger.debug(
                "Chunk %d starting %s via %s (url_idx=%d)",
                chunk_idx,
                work.current_range_header,
                lease.endpoint.label,
                url_idx,
            )
            self.reporter.on_chunk_start(
                chunk_idx,
                work.spec.size,
                lease.endpoint.label,
                resumed_bytes=work.written,
            )

            try:
                async with (
                    self._build_client(lease.endpoint) as client,
                    client.stream(
                        "GET",
                        url,
                        headers={"Range": work.current_range_header},
                    ) as resp,
                ):
                    logger.debug(
                        "Chunk %d via %s -> HTTP %d (Content-Range=%s, Content-Length=%s)",
                        chunk_idx,
                        lease.endpoint.label,
                        resp.status_code,
                        resp.headers.get("Content-Range"),
                        resp.headers.get("Content-Length"),
                    )
                    if resp.status_code == 200:
                        raise _SingleStreamFallback()
                    if resp.status_code == 416:
                        raise RangeNotSupportedError("HTTP 416 Range Not Satisfiable")
                    if resp.status_code >= 400:
                        raise TransferError(f"HTTP {resp.status_code} for chunk {chunk_idx}")

                    buf = bytearray()
                    last_speed_check = started

                    try:
                        async for piece in resp.aiter_bytes():
                            buf.extend(piece)
                            if len(buf) >= 256 * 1024:
                                data = bytes(buf)
                                await store.write_at(work.spec.start + work.written, data)
                                work.written += len(data)
                                bytes_this_attempt += len(data)
                                self.reporter.on_advance(len(data))
                                self.reporter.on_chunk_advance(chunk_idx, len(data))
                                buf.clear()

                            now = time.monotonic()
                            if now - last_speed_check >= 2.0:
                                last_speed_check = now
                                elapsed = now - started
                                speed_bps = bytes_this_attempt / elapsed
                                logger.debug(
                                    "Chunk %d via %s progress=%d/%d (%.1f KB/s)",
                                    chunk_idx,
                                    lease.endpoint.label,
                                    work.written + len(buf),
                                    work.spec.size,
                                    speed_bps / 1024.0,
                                )
                                if (
                                    self.min_speed_bps > 0
                                    and elapsed >= self.speed_grace_sec
                                    and speed_bps < self.min_speed_bps
                                ):
                                    raise _SlowProxyError(
                                        f"Proxy too slow ({speed_bps / 1024.0:.1f} KB/s)"
                                    )
                    finally:
                        if buf:
                            data = bytes(buf)
                            await store.write_at(work.spec.start + work.written, data)
                            work.written += len(data)
                            bytes_this_attempt += len(data)
                            self.reporter.on_advance(len(data))
                            self.reporter.on_chunk_advance(chunk_idx, len(data))

                if work.written != work.spec.size:
                    raise TransferError(
                        f"Chunk {chunk_idx} incomplete: got {work.written}/{work.spec.size} bytes"
                    )

                elapsed = max(0.001, time.monotonic() - started)
                throughput_bps = bytes_this_attempt / elapsed
                logger.debug(
                    "Chunk %d completed via %s in %.2fs (%.1f KB/s)",
                    chunk_idx,
                    lease.endpoint.label,
                    elapsed,
                    throughput_bps / 1024.0,
                )
                await store.mark_chunk_done(chunk_idx)
                self.reporter.on_chunk_finish(chunk_idx, ok=True)
                self.reporter.on_advance(0, chunks_done_delta=1)
                lease.mark_success(throughput_bps=throughput_bps)
                return True
            except _SingleStreamFallback:
                self.reporter.on_chunk_finish(chunk_idx, ok=False)
                lease.mark_success()
                raise
            except asyncio.CancelledError:
                self.reporter.on_chunk_finish(chunk_idx, ok=False)
                raise
            except Exception:
                self.reporter.on_chunk_finish(chunk_idx, ok=False)
                lease.mark_failure()
                raise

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
        self.reporter.on_start(total_size, 1, resumed_bytes=0, resumed_chunks=0)

        async with proxy_pool.acquire() as lease:
            started = time.monotonic()
            offset = 0
            self.reporter.on_chunk_start(0, total_size, lease.endpoint.label, resumed_bytes=0)
            try:
                async with (
                    self._build_client(lease.endpoint) as client,
                    client.stream("GET", url) as resp,
                ):
                    resp.raise_for_status()
                    async for piece in resp.aiter_bytes():
                        await store.write_at(offset, piece)
                        offset += len(piece)
                        self.reporter.on_advance(len(piece))
                        self.reporter.on_chunk_advance(0, len(piece))
                elapsed = max(0.001, time.monotonic() - started)
                self.reporter.on_chunk_finish(0, ok=True)
                self.reporter.on_advance(0, chunks_done_delta=1)
                lease.mark_success(throughput_bps=offset / elapsed)
            except Exception as exc:
                self.reporter.on_chunk_finish(0, ok=False)
                lease.mark_failure()
                detail = f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
                raise TransferError(f"Single-stream download failed: {detail}") from exc
