from __future__ import annotations

import json

import httpx
import pytest

from k2s_cli.api import K2SClient
from k2s_cli.app import DownloadUrlResolver
from k2s_cli.errors import NoWorkingProxyError
from k2s_cli.models import DIRECT, CaptchaChallenge, ProxyEndpoint
from k2s_cli.proxy import ProxyPool
from k2s_cli.reporting import NullProgressReporter


class _FakePrompter:
    def __init__(self, answers: list[str]) -> None:
        self._answers = iter(answers)
        self.channels_seen: list[str] = []

    async def solve(
        self,
        image_bytes: bytes,
        challenge: CaptchaChallenge,
        *,
        channel_label: str = "",
    ) -> str:
        self.channels_seen.append(channel_label)
        return next(self._answers)


async def test_url_resolver_concurrent_expansion_and_single_use_key():
    expand_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal expand_calls
        path = request.url.path
        if path.endswith("/requestCaptcha"):
            return httpx.Response(
                200,
                json={"challenge": "ch1", "captcha_url": "https://k2s.cc/c.png"},
            )
        if path.endswith("/c.png"):
            return httpx.Response(200, content=b"PNG")
        if path.endswith("/getUrl"):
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
                expand_calls += 1
                if expand_calls <= 2:
                    return httpx.Response(
                        200,
                        json={"status": "success", "url": f"https://dl.k2s.cc/{expand_calls}"},
                    )
                return httpx.Response(
                    406,
                    json={"status": "error", "errorCode": 40, "message": "Wrong key"},
                )
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    pool = ProxyPool([DIRECT], include_direct=True)
    resolver = DownloadUrlResolver(max_wait_sec=10, max_captcha_retries_per_proxy=2)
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

    assert len(urls) == 2


async def test_url_resolver_switches_proxy_after_captcha_retry_cap():
    rotating = ProxyEndpoint.parse("socks5://1.1.1.1:1080")
    good = ProxyEndpoint.parse("socks5://2.2.2.2:1080")

    def factory(ep: ProxyEndpoint) -> httpx.AsyncBaseTransport:
        def handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            if path.endswith("/requestCaptcha"):
                return httpx.Response(
                    200,
                    json={"challenge": "ch", "captcha_url": "https://k2s.cc/c.png"},
                )
            if path.endswith("/c.png"):
                return httpx.Response(200, content=b"PNG")
            if path.endswith("/getUrl"):
                body = json.loads(request.content.decode("utf-8"))
                if ep == rotating:
                    return httpx.Response(406, json={"status": "error", "errorCode": 31})
                if "free_download_key" in body:
                    return httpx.Response(
                        200,
                        json={"status": "success", "url": "https://dl.k2s.cc/ok"},
                    )
                return httpx.Response(
                    200,
                    json={"status": "success", "free_download_key": "fk", "time_wait": 0},
                )
            return httpx.Response(404)

        return httpx.MockTransport(handler)

    pool = ProxyPool(
        [rotating, good],
        include_direct=False,
        initial_latencies={rotating.uri: 5.0, good.uri: 50.0},
    )
    resolver = DownloadUrlResolver(max_wait_sec=10, max_captcha_retries_per_proxy=2)
    prompter = _FakePrompter(["a1", "a2", "a3"])

    async with K2SClient(transport_factory=factory) as client:
        urls = await resolver.resolve(
            client,
            "3157e50285e33",
            proxy_pool=pool,
            prompter=prompter,
            desired_count=1,
            reporter=NullProgressReporter(),
        )

    assert urls == ["https://dl.k2s.cc/ok"]
    assert prompter.channels_seen == [rotating.label, rotating.label, good.label]


async def test_url_resolver_blank_input_skips_proxy():
    p1 = ProxyEndpoint.parse("socks5://1.1.1.1:1080")
    p2 = ProxyEndpoint.parse("socks5://2.2.2.2:1080")

    def factory(ep: ProxyEndpoint) -> httpx.AsyncBaseTransport:
        def handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            if path.endswith("/requestCaptcha"):
                return httpx.Response(
                    200,
                    json={"challenge": "ch", "captcha_url": "https://k2s.cc/c.png"},
                )
            if path.endswith("/c.png"):
                return httpx.Response(200, content=b"PNG")
            return httpx.Response(406, json={"status": "error", "errorCode": 42})

        return httpx.MockTransport(handler)

    pool = ProxyPool([p1, p2], include_direct=False)
    resolver = DownloadUrlResolver(max_wait_sec=10)
    prompter = _FakePrompter(["", ""])

    async with K2SClient(transport_factory=factory) as client:
        with pytest.raises(NoWorkingProxyError):
            await resolver.resolve(
                client,
                "3157e50285e33",
                proxy_pool=pool,
                prompter=prompter,
                desired_count=1,
                reporter=NullProgressReporter(),
            )

    assert prompter.channels_seen == [p1.label, p2.label]
