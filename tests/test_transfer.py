from __future__ import annotations

import asyncio
import hashlib
import re

import httpx
import pytest

from k2s_cli.errors import ChecksumMismatchError
from k2s_cli.models import ProxyEndpoint
from k2s_cli.proxy.pool import ProxyPool
from k2s_cli.transfer import (
    DownloadEngine,
    SpeedMonitor,
    TransferStore,
    UrlPool,
    build_chunks,
    parse_size,
    verify_file,
)


def test_parse_size():
    assert parse_size("4M") == 4 * 1024 * 1024
    assert parse_size("512KB") == 512 * 1024
    assert parse_size("1024") == 1024
    with pytest.raises(ValueError):
        parse_size("0M")
    with pytest.raises(ValueError):
        parse_size("abc")


def test_build_chunks_exact_coverage():
    assert build_chunks(0, 100) == []
    chunks = build_chunks(1000, 300)
    assert [(c.index, c.start, c.end, c.size) for c in chunks] == [
        (0, 0, 299, 300),
        (1, 300, 599, 300),
        (2, 600, 899, 300),
        (3, 900, 999, 100),
    ]
    assert sum(c.size for c in chunks) == 1000


async def test_chunked_download_subchunk_resume(tmp_path):
    payload = bytes((i * 17) % 256 for i in range(1000))
    seen_ranges: list[str] = []

    class _PartialStream(httpx.AsyncByteStream):
        def __init__(self, data: bytes) -> None:
            self._data = data

        async def __aiter__(self):
            yield self._data[:150]
            raise httpx.ReadError("Simulated mid-chunk drop")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "HEAD":
            return httpx.Response(
                200,
                headers={"Content-Length": str(len(payload)), "Accept-Ranges": "bytes"},
            )
        rng = request.headers.get("Range", "")
        seen_ranges.append(rng)
        m = re.match(r"bytes=(\d+)-(\d+)", rng)
        assert m is not None
        start, end = int(m.group(1)), int(m.group(2))
        if start == 600:
            return httpx.Response(
                206,
                stream=_PartialStream(payload[start : end + 1]),
                headers={"Content-Range": f"bytes {start}-{end}/{len(payload)}"},
            )
        return httpx.Response(
            206,
            content=payload[start : end + 1],
            headers={"Content-Range": f"bytes {start}-{end}/{len(payload)}"},
        )

    transport = httpx.MockTransport(handler)
    p1 = ProxyEndpoint.parse("socks5://1.1.1.1:1080")
    p2 = ProxyEndpoint.parse("socks5://2.2.2.2:1080")
    pool = ProxyPool([p1, p2], include_direct=False)
    engine = DownloadEngine(
        max_chunk_retries=5,
        min_speed_bps=0,
        transport_factory=lambda _: transport,
    )
    out_file = tmp_path / "test.bin"
    result = await engine.download(
        file_id="f1",
        urls=["https://dl.k2s.cc/u0", "https://dl.k2s.cc/u1", "https://dl.k2s.cc/u2"],
        target_path=out_file,
        proxy_pool=pool,
        concurrency=3,
        chunk_size=300,
    )

    assert result == out_file
    assert out_file.read_bytes() == payload
    assert "bytes=750-899" in seen_ranges
    assert not out_file.with_name("test.bin.part").exists()
    assert not out_file.with_name("test.bin.k2s.meta.json").exists()

    expected_md5 = hashlib.md5(payload).hexdigest()
    verify_file(out_file, expected_size=len(payload), expected_md5=expected_md5)
    with pytest.raises(ChecksumMismatchError):
        verify_file(out_file, expected_size=len(payload) + 1)


async def test_slow_proxy_eviction_and_fast_takeover(tmp_path):
    payload = b"X" * 1000
    slow_ep = ProxyEndpoint.parse("socks5://1.1.1.1:1080")
    fast_ep = ProxyEndpoint.parse("socks5://2.2.2.2:1080")

    class _SlowStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b"X" * 10
            await asyncio.sleep(0.15)
            yield b"X" * 10

    def factory(ep: ProxyEndpoint) -> httpx.AsyncBaseTransport:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.method == "HEAD":
                return httpx.Response(
                    200,
                    headers={"Content-Length": str(len(payload)), "Accept-Ranges": "bytes"},
                )
            rng = request.headers.get("Range", "")
            m = re.match(r"bytes=(\d+)-(\d+)", rng)
            assert m is not None
            start, end = int(m.group(1)), int(m.group(2))
            if ep == slow_ep:
                return httpx.Response(
                    206,
                    stream=_SlowStream(),
                    headers={"Content-Range": f"bytes {start}-{end}/{len(payload)}"},
                )
            return httpx.Response(
                206,
                content=payload[start : end + 1],
                headers={"Content-Range": f"bytes {start}-{end}/{len(payload)}"},
            )

        return httpx.MockTransport(handler)

    pool = ProxyPool(
        [slow_ep, fast_ep],
        include_direct=False,
        initial_latencies={slow_ep.uri: 5.0, fast_ep.uri: 50.0},
    )
    engine = DownloadEngine(
        min_speed_bps=50_000,
        speed_grace_sec=0.05,
        max_chunk_retries=5,
        transport_factory=factory,
    )
    out_file = tmp_path / "evict.bin"
    await engine.download(
        file_id="f_slow",
        urls=["https://dl.k2s.cc/u0", "https://dl.k2s.cc/u1"],
        target_path=out_file,
        proxy_pool=pool,
        concurrency=2,
        chunk_size=500,
    )
    assert out_file.read_bytes() == payload
    snap = {item["uri"]: item for item in pool.snapshot()}
    assert snap[fast_ep.uri]["throughput_kbps"] > 0


async def test_single_stream_fallback_when_range_ignored(tmp_path):
    payload = b"hello-world-no-range-support" * 20

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "HEAD":
            return httpx.Response(
                200,
                headers={"Content-Length": str(len(payload)), "Accept-Ranges": "none"},
            )
        return httpx.Response(200, content=payload)

    transport = httpx.MockTransport(handler)
    pool = ProxyPool([ProxyEndpoint.parse("127.0.0.1:8080")], include_direct=False)
    engine = DownloadEngine(transport_factory=lambda _: transport)
    out_file = tmp_path / "fallback.bin"

    await engine.download(
        file_id="f2",
        urls=["https://dl.k2s.cc/file2"],
        target_path=out_file,
        proxy_pool=pool,
        concurrency=4,
        chunk_size=128,
    )
    assert out_file.read_bytes() == payload


async def test_speed_monitor_counts_sub_buffer_bytes():
    monitor = SpeedMonitor(min_speed_bps=15 * 1024, grace_sec=0.05)
    monitor.start()
    monitor.record(150 * 1024)
    await asyncio.sleep(0.06)
    assert monitor.total_bytes == 150 * 1024
    assert monitor.average_bps() > 100 * 1024
    assert monitor.is_too_slow() is False


async def test_busy_proxies_do_not_consume_chunk_retries(tmp_path):
    payload = b"ABCD" * 250
    p1 = ProxyEndpoint.parse("socks5://1.1.1.1:1080")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "HEAD":
            return httpx.Response(
                200,
                headers={"Content-Length": str(len(payload)), "Accept-Ranges": "bytes"},
            )
        rng = request.headers.get("Range", "")
        m = re.match(r"bytes=(\d+)-(\d+)", rng)
        assert m is not None
        start, end = int(m.group(1)), int(m.group(2))
        return httpx.Response(
            206,
            content=payload[start : end + 1],
            headers={"Content-Range": f"bytes {start}-{end}/{len(payload)}"},
        )

    pool = ProxyPool([p1], include_direct=False, max_in_flight_per_proxy=1)
    assert pool.effective_capacity() == 1
    engine = DownloadEngine(
        max_chunk_retries=1,
        transport_factory=lambda _: httpx.MockTransport(handler),
    )
    out_file = tmp_path / "cap.bin"
    await engine.download(
        file_id="f_cap",
        urls=["https://dl.k2s.cc/u0", "https://dl.k2s.cc/u1"],
        target_path=out_file,
        proxy_pool=pool,
        concurrency=8,
        chunk_size=250,
    )
    assert out_file.read_bytes() == payload


async def test_url_pool_exclusive_lease_and_conflict_cooldown():
    pool = UrlPool(["https://u0", "https://u1"])
    async with pool.acquire() as l0, pool.acquire() as l1:
        assert {l0.index, l1.index} == {0, 1}
        l0.mark_conflict(cooldown_sec=30.0)

    async with pool.acquire() as next_lease:
        assert next_lease.index == 1


async def test_http_409_does_not_penalize_proxy_or_consume_chunk_retries(tmp_path):
    payload = b"409-RESILIENT-" * 50  # 700 bytes
    p1 = ProxyEndpoint.parse("socks5://1.1.1.1:1080")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "HEAD":
            return httpx.Response(
                200,
                headers={"Content-Length": str(len(payload)), "Accept-Ranges": "bytes"},
            )
        if request.url.path == "/u0":
            return httpx.Response(409, text="Too many connections")
        rng = request.headers.get("Range", "")
        m = re.match(r"bytes=(\d+)-(\d+)", rng)
        assert m is not None
        start, end = int(m.group(1)), int(m.group(2))
        return httpx.Response(
            206,
            content=payload[start : end + 1],
            headers={"Content-Range": f"bytes {start}-{end}/{len(payload)}"},
        )

    pool = ProxyPool([p1], include_direct=False, max_in_flight_per_proxy=2)
    engine = DownloadEngine(
        max_chunk_retries=1,
        transport_factory=lambda _: httpx.MockTransport(handler),
    )
    out_file = tmp_path / "resilient.bin"
    await engine.download(
        file_id="f_409",
        urls=["https://dl.k2s.cc/u0", "https://dl.k2s.cc/u1"],
        target_path=out_file,
        proxy_pool=pool,
        concurrency=2,
        chunk_size=350,
    )
    assert out_file.read_bytes() == payload
    snap = pool.snapshot()[0]
    assert snap["fail_count"] == 0


async def test_hung_socks5_stream_connect_is_guarded_by_hard_timeout(tmp_path):
    payload = b"GUARDED-" * 50  # 400 bytes
    hung_ep = ProxyEndpoint.parse("socks5://1.1.1.1:1080")
    good_ep = ProxyEndpoint.parse("socks5://2.2.2.2:1080")

    def factory(ep: ProxyEndpoint) -> httpx.AsyncBaseTransport:
        async def handler(request: httpx.Request) -> httpx.Response:
            if ep == hung_ep and request.method == "GET":
                await asyncio.sleep(10.0)
            if request.method == "HEAD":
                return httpx.Response(
                    200,
                    headers={"Content-Length": str(len(payload)), "Accept-Ranges": "bytes"},
                )
            rng = request.headers.get("Range", "")
            m = re.match(r"bytes=(\d+)-(\d+)", rng)
            assert m is not None
            start, end = int(m.group(1)), int(m.group(2))
            return httpx.Response(
                206,
                content=payload[start : end + 1],
                headers={"Content-Range": f"bytes {start}-{end}/{len(payload)}"},
            )

        return httpx.MockTransport(handler)

    pool = ProxyPool(
        [hung_ep, good_ep],
        include_direct=False,
        initial_latencies={hung_ep.uri: 5.0, good_ep.uri: 50.0},
    )
    engine = DownloadEngine(
        request_timeout_sec=0.1,
        stall_timeout_sec=0.1,
        max_chunk_retries=5,
        transport_factory=factory,
    )
    out_file = tmp_path / "guarded.bin"
    await engine.download(
        file_id="f_guard",
        urls=["https://dl.k2s.cc/u0", "https://dl.k2s.cc/u1"],
        target_path=out_file,
        proxy_pool=pool,
        concurrency=2,
        chunk_size=200,
    )
    assert out_file.read_bytes() == payload


def test_transfer_store_persistent_handle_and_finalize(tmp_path):
    target = tmp_path / "out.bin"
    with TransferStore(target) as store:
        store.init_or_load(
            file_id="f_store",
            total_size=10,
            chunk_size=5,
            accept_ranges=True,
        )
        asyncio.run(store.write_at(0, b"HELLO"))
        asyncio.run(store.write_at(5, b"WORLD"))
        final = store.finalize()
    assert final == target
    assert target.read_bytes() == b"HELLOWORLD"
