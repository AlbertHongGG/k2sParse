from __future__ import annotations

import asyncio
import logging
from urllib.parse import urlparse

from ..api import K2SClient
from ..captcha import CaptchaPrompter
from ..errors import (
    CooldownError,
    FileNotAvailableError,
    InvalidCaptchaError,
    InvalidFreeKeyError,
    NoWorkingProxyError,
)
from ..models import DownloadTicket, ProxyEndpoint
from ..proxy import ProxyPool
from ..transfer import ProgressReporter

logger = logging.getLogger(__name__)


class DownloadUrlResolver:
    """Resolves download URLs keeping captcha + getUrl on the same proxy channel."""

    def __init__(
        self,
        *,
        max_wait_sec: int = 45,
        max_captcha_retries_per_proxy: int = 2,
    ) -> None:
        self.max_wait_sec = max_wait_sec
        self.max_captcha_retries_per_proxy = max_captcha_retries_per_proxy

    async def _countdown(
        self,
        seconds: int,
        label: str,
        reporter: ProgressReporter,
    ) -> None:
        for remaining in range(seconds, 0, -1):
            reporter.on_live_status(f"[{label}] Waiting free download countdown: {remaining}s...")
            await asyncio.sleep(1)

    async def _request_slot_via_proxy(
        self,
        client: K2SClient,
        file_id: str,
        *,
        proxy: ProxyEndpoint,
        prompter: CaptchaPrompter,
        reporter: ProgressReporter,
    ) -> DownloadTicket | None:
        """Run captcha + getUrl on a single proxy; returns None if proxy should be skipped."""
        captcha_attempts = 0
        while True:
            reporter.on_live_status(f"[{proxy.label}] Requesting captcha challenge...")
            challenge = await client.request_captcha(proxy=proxy)
            img_bytes = await client.fetch_captcha_image(challenge.captcha_url, proxy=proxy)
            reporter.on_live_status("")

            answer = await prompter.solve(img_bytes, challenge, channel_label=proxy.label)
            if not answer:
                reporter.on_status(f"Skipped {proxy.label}.")
                return None

            while True:
                reporter.on_live_status(f"[{proxy.label}] Submitting captcha...")
                try:
                    return await client.get_url(
                        file_id,
                        captcha_challenge=challenge.challenge,
                        captcha_response=answer,
                        proxy=proxy,
                    )
                except InvalidCaptchaError:
                    captcha_attempts += 1
                    reporter.on_live_status("")
                    if captcha_attempts >= self.max_captcha_retries_per_proxy:
                        reporter.on_status(
                            f"Proxy {proxy.label} failed captcha {captcha_attempts} times "
                            "(possible rotating IP); switching channel..."
                        )
                        return None
                    reporter.on_status(f"[{proxy.label}] Invalid captcha, retrying...")
                    break
                except CooldownError as exc:
                    wait = exc.time_wait or 60
                    if wait > self.max_wait_sec:
                        return None
                    await self._countdown(wait, proxy.label, reporter)
                except FileNotAvailableError:
                    # errorCode 42 on a specific proxy IP means that IP is blocked for downloads
                    return None

    async def resolve(
        self,
        client: K2SClient,
        file_id: str,
        *,
        proxy_pool: ProxyPool,
        prompter: CaptchaPrompter,
        desired_count: int,
        reporter: ProgressReporter,
    ) -> list[str]:
        if client.access_token:
            ticket = await client.get_url(file_id)
            if ticket.url:
                reporter.on_status("Acquired authenticated download URL.")
                return [ticket.url]

        tried: set[str] = set()
        total_channels = len(proxy_pool)

        try:
            while len(tried) < total_channels:
                try:
                    async with proxy_pool.acquire(exclude_uris=tried) as lease:
                        ep = lease.endpoint
                        tried.add(ep.uri)
                        logger.debug(
                            "Resolver trying channel %d/%d: %s",
                            len(tried),
                            total_channels,
                            ep.label,
                        )
                        reporter.on_live_status(
                            f"Trying channel ({len(tried)}/{total_channels}): {ep.label}..."
                        )
                        try:
                            ticket = await self._request_slot_via_proxy(
                                client,
                                file_id,
                                proxy=ep,
                                prompter=prompter,
                                reporter=reporter,
                            )
                        except Exception as exc:
                            logger.debug(
                                "Resolver channel %s exception: %s: %s",
                                ep.label,
                                type(exc).__name__,
                                exc,
                            )
                            lease.mark_failure()
                            continue

                        if ticket is None:
                            logger.debug("Resolver channel %s skipped/rejected", ep.label)
                            lease.mark_failure(cooldown_sec=300.0)
                            continue

                        if ticket.url:
                            lease.mark_success()
                            reporter.on_live_status("")
                            reporter.on_status(f"Acquired download URL via {ep.label}.")
                            logger.debug(
                                "Resolver direct URL acquired via %s (host=%s)",
                                ep.label,
                                urlparse(ticket.url).netloc,
                            )
                            return [ticket.url]

                        if ticket.time_wait > self.max_wait_sec:
                            logger.debug(
                                "Resolver channel %s time_wait=%ds > max_wait=%ds",
                                ep.label,
                                ticket.time_wait,
                                self.max_wait_sec,
                            )
                            lease.mark_failure(cooldown_sec=float(ticket.time_wait))
                            continue

                        if ticket.time_wait > 0:
                            await self._countdown(ticket.time_wait, ep.label, reporter)

                        if not ticket.free_download_key:
                            logger.debug("Resolver channel %s missing free_download_key", ep.label)
                            lease.mark_failure()
                            continue

                        reporter.on_live_status(
                            f"[{ep.label}] Expanding {desired_count} download URLs..."
                        )
                        urls = await self._expand_free_key(
                            client,
                            file_id,
                            free_key=ticket.free_download_key,
                            desired_count=desired_count,
                            proxy=ep,
                        )
                        if urls:
                            lease.mark_success()
                            reporter.on_live_status("")
                            reporter.on_status(
                                f"Acquired {len(urls)}/{desired_count} download URL(s) "
                                f"via {ep.label}."
                            )
                            hosts = [urlparse(u).netloc for u in urls]
                            logger.debug(
                                "Resolver expanded %d/%d URLs via %s (hosts=%s)",
                                len(urls),
                                desired_count,
                                ep.label,
                                hosts,
                            )
                            return urls
                        logger.debug("Resolver failed to expand key via %s", ep.label)
                        lease.mark_failure()
                except NoWorkingProxyError:
                    break
        finally:
            reporter.on_live_status("")

        raise NoWorkingProxyError("Failed to obtain a free download URL from any channel.")

    @staticmethod
    async def _expand_free_key(
        client: K2SClient,
        file_id: str,
        *,
        free_key: str,
        desired_count: int,
        proxy: ProxyEndpoint,
    ) -> list[str]:
        sem = asyncio.Semaphore(5)
        urls: list[str] = []
        seen: set[str] = set()
        key_rejected = False

        async def _one() -> str | None:
            nonlocal key_rejected
            async with sem:
                try:
                    ticket = await client.get_url(
                        file_id,
                        free_download_key=free_key,
                        proxy=proxy,
                    )
                    return ticket.url
                except InvalidFreeKeyError:
                    key_rejected = True
                    return None
                except Exception:
                    return None

        for _round in range(2):
            missing = max(0, desired_count - len(urls))
            if missing == 0 or key_rejected:
                break
            results = await asyncio.gather(*(_one() for _ in range(missing)))
            for u in results:
                if u and u not in seen:
                    seen.add(u)
                    urls.append(u)

        return urls
