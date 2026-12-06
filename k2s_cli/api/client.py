from __future__ import annotations

import asyncio
import logging
import re
import time
from collections.abc import Callable
from typing import Any

import httpx

from ..errors import InvalidURLError, K2SAPIError, NonJSONResponseError, map_api_error
from ..models import DIRECT, CaptchaChallenge, DownloadTicket, FileInfo, ProxyEndpoint

logger = logging.getLogger(__name__)

_URL_PATTERN = re.compile(
    r"^https?://(?:www\.)?(?:k2s\.cc|keep2share\.cc|tezfiles\.com|fboom\.me)/file/([a-zA-Z0-9]+)",
    re.IGNORECASE,
)
_BARE_ID_PATTERN = re.compile(r"^[a-zA-Z0-9]{8,24}$")

TransportFactory = Callable[[ProxyEndpoint], httpx.AsyncBaseTransport] | None


def extract_file_id(url_or_id: str) -> str:
    text = url_or_id.strip()
    match = _URL_PATTERN.match(text)
    if match:
        return match.group(1)
    if _BARE_ID_PATTERN.match(text):
        return text
    raise InvalidURLError(f"Invalid Keep2Share URL or file ID: {url_or_id!r}")


class K2SClient:
    """Async Keep2Share API v2 client with per-proxy client pooling and defensive parsing."""

    def __init__(
        self,
        *,
        domain: str = "k2s.cc",
        timeout_sec: float = 20.0,
        user_agent: str = "k2s-cli/0.1",
        access_token: str | None = None,
        transport_factory: TransportFactory = None,
    ) -> None:
        self.base_url = f"https://{domain}/api/v2"
        self.timeout_sec = timeout_sec
        self.user_agent = user_agent
        self.access_token = access_token
        self.transport_factory = transport_factory
        self._clients: dict[str, httpx.AsyncClient] = {}

    async def __aenter__(self) -> K2SClient:
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        for client in self._clients.values():
            await client.aclose()
        self._clients.clear()

    def _get_client(self, proxy: ProxyEndpoint) -> httpx.AsyncClient:
        client = self._clients.get(proxy.uri)
        if client is None:
            kwargs: dict[str, Any] = {
                "timeout": self.timeout_sec,
                "headers": {"User-Agent": self.user_agent},
                "follow_redirects": True,
            }
            if self.transport_factory is not None:
                kwargs["transport"] = self.transport_factory(proxy)
            elif proxy.httpx_proxy is not None:
                kwargs["proxy"] = proxy.httpx_proxy
            client = httpx.AsyncClient(**kwargs)
            self._clients[proxy.uri] = client
        return client

    async def _post_json(
        self,
        endpoint: str,
        payload: dict[str, Any],
        *,
        proxy: ProxyEndpoint = DIRECT,
    ) -> dict[str, Any]:
        client = self._get_client(proxy)
        started = time.monotonic()
        hard_timeout = self.timeout_sec + min(2.0, self.timeout_sec)
        resp = await asyncio.wait_for(
            client.post(f"{self.base_url}/{endpoint}", json=payload),
            timeout=hard_timeout,
        )
        elapsed_ms = (time.monotonic() - started) * 1000.0

        try:
            data = resp.json()
        except ValueError as exc:
            logger.debug(
                "POST /%s via %s -> non-JSON HTTP %d (%.0fms): %s",
                endpoint,
                proxy.label,
                resp.status_code,
                elapsed_ms,
                resp.text[:160],
            )
            raise NonJSONResponseError(
                resp.status_code,
                resp.headers.get("Content-Type"),
                resp.text,
            ) from exc

        if not isinstance(data, dict):
            logger.debug(
                "POST /%s via %s -> unexpected JSON %s HTTP %d (%.0fms)",
                endpoint,
                proxy.label,
                type(data).__name__,
                resp.status_code,
                elapsed_ms,
            )
            raise NonJSONResponseError(
                resp.status_code,
                resp.headers.get("Content-Type"),
                resp.text,
            )

        if data.get("status") == "error" or resp.status_code >= 400:
            err = map_api_error(data, http_status=resp.status_code)
            logger.debug(
                "POST /%s via %s -> HTTP %d (%.0fms) error=%s code=%s msg=%r",
                endpoint,
                proxy.label,
                resp.status_code,
                elapsed_ms,
                type(err).__name__,
                err.error_code,
                data.get("message"),
            )
            raise err

        logger.debug(
            "POST /%s via %s -> HTTP %d (%.0fms) ok",
            endpoint,
            proxy.label,
            resp.status_code,
            elapsed_ms,
        )
        return data

    async def test(self, *, proxy: ProxyEndpoint = DIRECT) -> bool:
        data = await self._post_json("test", {}, proxy=proxy)
        return data.get("status") == "success"

    async def get_files_info(
        self,
        file_ids: list[str],
        *,
        extended_info: bool = False,
        proxy: ProxyEndpoint = DIRECT,
    ) -> list[FileInfo]:
        data = await self._post_json(
            "getFilesInfo",
            {"ids": file_ids, "extended_info": extended_info},
            proxy=proxy,
        )
        results: list[FileInfo] = []
        for item in data.get("files", []):
            results.append(
                FileInfo(
                    file_id=str(item["id"]),
                    name=str(item.get("name") or item["id"]),
                    size=int(item.get("size") or 0),
                    is_available=bool(item.get("is_available", False)),
                    is_available_for_free=bool(item.get("isAvailableForFree", False)),
                    access=str(item.get("access") or "public"),
                    is_folder=bool(item.get("is_folder", False)),
                    md5=item.get("md5"),
                )
            )
        return results

    async def request_captcha(self, *, proxy: ProxyEndpoint = DIRECT) -> CaptchaChallenge:
        data = await self._post_json("requestCaptcha", {}, proxy=proxy)
        return CaptchaChallenge(
            challenge=str(data["challenge"]),
            captcha_url=str(data["captcha_url"]),
        )

    async def fetch_captcha_image(
        self,
        captcha_url: str,
        *,
        proxy: ProxyEndpoint = DIRECT,
    ) -> bytes:
        client = self._get_client(proxy)
        hard_timeout = self.timeout_sec + min(2.0, self.timeout_sec)
        resp = await asyncio.wait_for(client.get(captcha_url), timeout=hard_timeout)
        resp.raise_for_status()
        return resp.content

    async def get_url(
        self,
        file_id: str,
        *,
        free_download_key: str | None = None,
        captcha_challenge: str | None = None,
        captcha_response: str | None = None,
        access_token: str | None = None,
        proxy: ProxyEndpoint = DIRECT,
    ) -> DownloadTicket:
        payload: dict[str, Any] = {"file_id": file_id}
        token = access_token or self.access_token
        if token:
            payload["access_token"] = token
        if free_download_key:
            payload["free_download_key"] = free_download_key
        if captcha_challenge is not None:
            payload["captcha_challenge"] = captcha_challenge
        if captcha_response is not None:
            payload["captcha_response"] = captcha_response

        data = await self._post_json("getUrl", payload, proxy=proxy)
        return DownloadTicket(
            file_id=file_id,
            free_download_key=data.get("free_download_key"),
            time_wait=int(data.get("time_wait") or 0),
            url=data.get("url"),
        )

    async def login(
        self,
        username: str,
        password: str,
        *,
        proxy: ProxyEndpoint = DIRECT,
    ) -> str:
        data = await self._post_json(
            "login",
            {"username": username, "password": password},
            proxy=proxy,
        )
        token = data.get("auth_token") or data.get("access_token")
        if not token:
            raise K2SAPIError("Login succeeded but no auth_token was returned", payload=data)
        return str(token)
