from __future__ import annotations

import json

import httpx
import pytest

from k2s_cli.api import K2SClient, extract_file_id
from k2s_cli.errors import (
    CooldownError,
    InvalidCaptchaError,
    InvalidURLError,
    NonJSONResponseError,
    PremiumOnlyError,
    ReCaptchaRequiredError,
)
from k2s_cli.models import ProxyEndpoint


def test_extract_file_id():
    url = "https://k2s.cc/file/3157e50285e33/Love%20is%20Undead.rar"
    assert extract_file_id(url) == "3157e50285e33"
    assert extract_file_id("https://keep2share.cc/file/abc123def456") == "abc123def456"
    assert extract_file_id("3157e50285e33") == "3157e50285e33"

    with pytest.raises(InvalidURLError):
        extract_file_id("https://example.com/file/1234567890")


async def test_k2s_client_happy_paths():
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/test"):
            return httpx.Response(200, json={"status": "success", "code": 200})
        if path.endswith("/getFilesInfo"):
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "files": [
                        {
                            "id": "3157e50285e33",
                            "name": "Love is Undead.rar",
                            "size": 336679368,
                            "is_available": True,
                            "isAvailableForFree": True,
                        }
                    ],
                },
            )
        if path.endswith("/requestCaptcha"):
            return httpx.Response(
                200,
                json={"challenge": "ch1", "captcha_url": "https://k2s.cc/cap.png"},
            )
        if path.endswith("/cap.png"):
            return httpx.Response(200, content=b"PNGDATA")
        if path.endswith("/getUrl"):
            body = json.loads(request.content.decode("utf-8"))
            if "free_download_key" in body:
                return httpx.Response(200, json={"status": "success", "url": "https://dl.k2s.cc/f"})
            return httpx.Response(
                200,
                json={"status": "success", "free_download_key": "k1", "time_wait": 30},
            )
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    async with K2SClient(transport_factory=lambda _: transport) as client:
        assert await client.test() is True
        infos = await client.get_files_info(["3157e50285e33"])
        assert len(infos) == 1
        assert infos[0].name == "Love is Undead.rar"
        assert infos[0].size == 336679368
        assert infos[0].is_available_for_free is True

        cap = await client.request_captcha()
        assert cap.challenge == "ch1"
        img = await client.fetch_captcha_image(cap.captcha_url)
        assert img == b"PNGDATA"

        ticket1 = await client.get_url(
            "3157e50285e33",
            captcha_challenge="ch1",
            captcha_response="abc",
        )
        assert ticket1.free_download_key == "k1"
        assert ticket1.time_wait == 30

        ticket2 = await client.get_url("3157e50285e33", free_download_key="k1")
        assert ticket2.url == "https://dl.k2s.cc/f"


async def test_k2s_client_error_mapping_and_non_json():
    responses = [
        httpx.Response(
            406,
            json={"status": "error", "errorCode": 31, "message": "Invalid captcha"},
        ),
        httpx.Response(406, json={"status": "error", "errorCode": 33, "message": "reCAPTCHA"}),
        httpx.Response(
            406,
            json={"status": "error", "errorCode": 41, "message": "Wait", "time_wait": 120},
        ),
        httpx.Response(403, json={"status": "error", "errorCode": 43, "message": "Premium only"}),
        httpx.Response(
            403,
            text="<html>Cloudflare Challenge</html>",
            headers={"Content-Type": "text/html"},
        ),
    ]
    idx = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal idx
        resp = responses[idx]
        idx += 1
        return resp

    transport = httpx.MockTransport(handler)
    async with K2SClient(transport_factory=lambda _: transport) as client:
        with pytest.raises(InvalidCaptchaError):
            await client.get_url("3157e50285e33")
        with pytest.raises(ReCaptchaRequiredError):
            await client.get_url("3157e50285e33")
        with pytest.raises(CooldownError) as exc_info:
            await client.get_url("3157e50285e33")
        assert exc_info.value.time_wait == 120
        with pytest.raises(PremiumOnlyError):
            await client.get_url("3157e50285e33")
        with pytest.raises(NonJSONResponseError) as html_exc:
            await client.get_url("3157e50285e33")
        assert html_exc.value.status_code == 403
        assert ProxyEndpoint.parse("127.0.0.1:8080").host == "127.0.0.1"
