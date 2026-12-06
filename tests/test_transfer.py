from __future__ import annotations

import hashlib
import re

import httpx
import pytest

from k2s_cli.errors import ChecksumMismatchError
from k2s_cli.models import DIRECT, ProxyEndpoint
from k2s_cli.proxy.pool import ProxyPool
from k2s_cli.transfer import DownloadEngine, build_chunks, parse_size, verify_file


def test_parse_size():
    assert parse_size("16M") == 16 * 1024 * 1024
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


async def test_chunked_download_and_resume(tmp_path):
    payload = bytes((i * 17) % 256 for i in range(1000))
    calls_for_chunk2 = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls_for_chunk2
        if request.method == "HEAD":
            return httpx.Response(
                200,
                headers={"Content-Length": str(len(payload)), "Accept-Ranges": "bytes"},
            )
        rng = request.headers.get("Range", "")
        m = re.match(r"bytes=(\d+)-(\d+)", rng)
        assert m is not None
        start, end = int(m.group(1)), int(m.group(2))
        if start == 600 and calls_for_chunk2 == 0:
            calls_for_chunk2 += 1
            return httpx.Response(503, text="Temporary error")
        return httpx.Response(
            206,
            content=payload[start : end + 1],
            headers={"Content-Range": f"bytes {start}-{end}/{len(payload)}"},
        )

    transport = httpx.MockTransport(handler)
    pool = ProxyPool([DIRECT], include_direct=True)
    engine = DownloadEngine(
        max_chunk_retries=3,
        transport_factory=lambda _: transport,
    )
    out_file = tmp_path / "test.bin"
    result = await engine.download(
        file_id="f1",
        urls=["https://dl.k2s.cc/file"],
        target_path=out_file,
        proxy_pool=pool,
        concurrency=3,
        chunk_size=300,
    )

    assert result == out_file
    assert out_file.read_bytes() == payload
    assert not out_file.with_name("test.bin.part").exists()
    assert not out_file.with_name("test.bin.k2s.meta.json").exists()

    expected_md5 = hashlib.md5(payload).hexdigest()
    verify_file(out_file, expected_size=len(payload), expected_md5=expected_md5)
    with pytest.raises(ChecksumMismatchError):
        verify_file(out_file, expected_size=len(payload) + 1)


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
