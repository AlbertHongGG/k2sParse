from __future__ import annotations

import json

import httpx

from k2s_cli.api import K2SClient
from k2s_cli.app import DownloadUrlResolver
from k2s_cli.models import DIRECT, CaptchaChallenge, ProxyEndpoint
from k2s_cli.proxy import ProxyPool
from k2s_cli.transfer import NullProgressReporter


class _FakePrompter:
    def __init__(self, answers: list[str]) -> None:
        self._answers = iter(answers)

    async def solve(self, image_bytes: bytes, challenge: CaptchaChallenge) -> str:
        return next(self._answers)


async def test_url_resolver_retries_invalid_captcha_and_handles_single_use_key():
    get_url_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal get_url_calls
        path = request.url.path
        if path.endswith("/requestCaptcha"):
            return httpx.Response(200, json={"challenge": "ch1", "captcha_url": "https://k2s.cc/c.png"})
        if path.endswith("/c.png"):
            return httpx.Response(200, content=b"PNG")
        if path.endswith("/getUrl"):
            get_url_calls += 1
            body = json.loads(request.content.decode("utf-8"))
            if body.get("captcha_response") == "wrong":
                return httpx.Response(
                    406,
                    json={"status": "error", "errorCode": 31, "message": "Invalid"},
                )
            if body.get("captcha_response") == "right":
                return httpx.Response(
                    200,
                    json={"status": "success", "free_download_key": "fk1", "time_wait": 0},
                )
            if body.get("free_download_key") == "fk1":
                if get_url_calls == 3:
                    return httpx.Response(200, json={"status": "success", "url": "https://dl.k2s.cc/1"})
                return httpx.Response(
                    406,
                    json={"status": "error", "errorCode": 40, "message": "Wrong key"},
                )
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    pool = ProxyPool([DIRECT], include_direct=True)
    resolver = DownloadUrlResolver(max_wait_sec=10)
    prompter = _FakePrompter(["wrong", "right"])

    async with K2SClient(transport_factory=lambda _: transport) as client:
        urls = await resolver.resolve(
            client,
            "3157e50285e33",
            proxy_pool=pool,
            prompter=prompter,
            desired_count=4,
            reporter=NullProgressReporter(),
        )

    assert urls == ["https://dl.k2s.cc/1"]


async def test_url_resolver_skips_long_cooldown_proxy():
    slow_proxy = ProxyEndpoint.parse("http://1.1.1.1:8080")

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/requestCaptcha"):
            return httpx.Response(200, json={"challenge": "ch", "captcha_url": "https://k2s.cc/c.png"})
        if path.endswith("/c.png"):
            return httpx.Response(200, content=b"PNG")
        if path.endswith("/getUrl"):
            return httpx.Response(
                200,
                json={"status": "success", "free_download_key": "fk", "time_wait": 120},
            )
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    pool = ProxyPool([slow_proxy], include_direct=False)
    resolver = DownloadUrlResolver(max_wait_sec=30)

    async with K2SClient(transport_factory=lambda _: transport) as client:
        try:
            await resolver.resolve(
                client,
                "3157e50285e33",
                proxy_pool=pool,
                prompter=_FakePrompter(["ok"]),
                desired_count=1,
                reporter=NullProgressReporter(),
            )
            raise AssertionError("Expected NoWorkingProxyError")
        except Exception as exc:
            assert "Failed to obtain" in str(exc)
