from __future__ import annotations

import asyncio

from ..api import K2SClient
from ..captcha import CaptchaPrompter
from ..errors import (
    CooldownError,
    InvalidCaptchaError,
    InvalidFreeKeyError,
    NoWorkingProxyError,
)
from ..proxy import ProxyPool
from ..transfer import ProgressReporter


class DownloadUrlResolver:
    """Resolves one or more temporary download URLs via authenticated or free captcha flow."""

    def __init__(self, *, max_wait_sec: int = 45) -> None:
        self.max_wait_sec = max_wait_sec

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
                return [ticket.url]

        reporter.on_status("Requesting captcha challenge...")
        challenge = await client.request_captcha()
        img_bytes = await client.fetch_captcha_image(challenge.captcha_url)
        answer = await prompter.solve(img_bytes, challenge)

        attempts = max(1, len(proxy_pool))
        for _ in range(attempts):
            async with proxy_pool.acquire() as lease:
                ep = lease.endpoint
                reporter.on_status(f"Requesting download slot via {ep.label}...")
                ticket = None

                while True:
                    try:
                        ticket = await client.get_url(
                            file_id,
                            captcha_challenge=challenge.challenge,
                            captcha_response=answer,
                            proxy=ep,
                        )
                        break
                    except InvalidCaptchaError:
                        reporter.on_status("Invalid captcha, requesting a new challenge...")
                        challenge = await client.request_captcha(proxy=ep)
                        img_bytes = await client.fetch_captcha_image(
                            challenge.captcha_url,
                            proxy=ep,
                        )
                        answer = await prompter.solve(img_bytes, challenge)
                    except CooldownError as exc:
                        wait = exc.time_wait or 60
                        if wait > self.max_wait_sec:
                            lease.mark_failure(cooldown_sec=float(wait))
                            ticket = None
                            break
                        reporter.on_status(f"[{ep.label}] Cooldown {wait}s...")
                        await asyncio.sleep(wait)
                    except Exception:
                        lease.mark_failure()
                        ticket = None
                        break

                if ticket is None:
                    continue

                if ticket.url:
                    lease.mark_success()
                    return [ticket.url]

                if ticket.time_wait > self.max_wait_sec:
                    lease.mark_failure(cooldown_sec=float(ticket.time_wait))
                    continue

                if ticket.time_wait > 0:
                    reporter.on_status(f"[{ep.label}] Waiting {ticket.time_wait}s...")
                    await asyncio.sleep(ticket.time_wait)

                if not ticket.free_download_key:
                    lease.mark_failure()
                    continue

                urls = await self._expand_free_key(
                    client,
                    file_id,
                    free_key=ticket.free_download_key,
                    desired_count=desired_count,
                    proxy=ep,
                )
                if urls:
                    lease.mark_success()
                    return urls
                lease.mark_failure()

        raise NoWorkingProxyError("Failed to obtain a free download URL from any channel.")

    @staticmethod
    async def _expand_free_key(
        client: K2SClient,
        file_id: str,
        *,
        free_key: str,
        desired_count: int,
        proxy,
    ) -> list[str]:
        urls: list[str] = []
        for _ in range(max(1, desired_count)):
            try:
                ticket = await client.get_url(
                    file_id,
                    free_download_key=free_key,
                    proxy=proxy,
                )
                if ticket.url:
                    urls.append(ticket.url)
            except InvalidFreeKeyError:
                break
            except Exception:
                break
        return urls
