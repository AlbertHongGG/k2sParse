from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path

import httpx

from ..api import K2SClient, extract_file_id
from ..captcha import CaptchaPrompter
from ..config import AppConfig
from ..errors import (
    CooldownError,
    FileNotAvailableError,
    InvalidCaptchaError,
    InvalidFreeKeyError,
    NoWorkingProxyError,
    PremiumOnlyError,
)
from ..models import FileInfo, HealthResult, ProxyEndpoint
from ..proxy import (
    CachedProxyEntry,
    FileProvider,
    K2SProxyChecker,
    ProxyCache,
    ProxyPool,
    ProxyProvider,
    StaticProvider,
    build_provider,
)
from ..transfer import DownloadEngine, ProgressReporter, verify_file

_ILLEGAL_CHARS = re.compile(r'[<>:"/\\|?*\x00-\x1f]')


def sanitize_filename(name: str) -> str:
    base = Path(name).name
    cleaned = _ILLEGAL_CHARS.sub("_", base).strip(". ")
    return cleaned or "download.bin"


def resolve_output_path(
    output: Path | None,
    original_name: str,
    *,
    overwrite: bool = False,
) -> Path:
    safe_name = sanitize_filename(original_name)
    if output is None:
        target = Path.cwd() / safe_name
    elif output.exists() and output.is_dir() or str(output).endswith(("/", "\\")):
        target = output / safe_name
    else:
        target = output

    if overwrite or not target.exists():
        return target

    stem = target.stem
    suffix = target.suffix
    counter = 1
    while True:
        candidate = target.with_name(f"{stem} ({counter}){suffix}")
        if not candidate.exists():
            return candidate
        counter += 1


def load_saved_token(cfg: AppConfig) -> str | None:
    if cfg.access_token:
        return cfg.access_token
    if not cfg.auth_file.exists():
        return None
    try:
        data = json.loads(cfg.auth_file.read_text(encoding="utf-8"))
        tok = data.get("access_token")
        return str(tok) if tok else None
    except (OSError, json.JSONDecodeError):
        return None


def save_token(cfg: AppConfig, token: str) -> None:
    cfg.config_dir.mkdir(parents=True, exist_ok=True)
    cfg.auth_file.write_text(json.dumps({"access_token": token}, indent=2), encoding="utf-8")


def clear_token(cfg: AppConfig) -> bool:
    if cfg.auth_file.exists():
        cfg.auth_file.unlink()
        return True
    return False


class K2SService:
    """High-level application orchestrator coordinating API, ProxyPool, Captcha, and Transfer."""

    def __init__(self, config: AppConfig) -> None:
        self.config = config
        self.cache = ProxyCache(config.proxy_cache_file, ttl_sec=config.proxy_cache_ttl_sec)

    def _build_client(self) -> K2SClient:
        return K2SClient(
            domain=self.config.api_domain,
            timeout_sec=self.config.request_timeout_sec,
            user_agent=self.config.user_agent,
            access_token=load_saved_token(self.config),
        )

    async def get_info(self, url_or_id: str) -> FileInfo:
        file_id = extract_file_id(url_or_id)
        async with self._build_client() as client:
            infos = await client.get_files_info([file_id], extended_info=True)
        if not infos:
            raise FileNotAvailableError("File not found", error_code=42)
        return infos[0]

    async def refresh_proxies(
        self,
        *,
        sources: list[str] | None = None,
        proxy_file: Path | None = None,
        static_proxies: list[str] | None = None,
        concurrency: int | None = None,
        save_cache: bool = True,
    ) -> list[HealthResult]:
        providers: list[ProxyProvider] = []
        if static_proxies:
            providers.append(StaticProvider(static_proxies))
        if proxy_file:
            providers.append(FileProvider(proxy_file))
        for src in sources or []:
            providers.append(build_provider(src))

        candidates: list[ProxyEndpoint] = []
        seen: set[str] = set()
        async with httpx.AsyncClient(timeout=self.config.request_timeout_sec) as http:
            for provider in providers:
                fetched = await provider.fetch(http)
                for ep in fetched:
                    if ep.uri not in seen:
                        seen.add(ep.uri)
                        candidates.append(ep)

        if not candidates:
            return []

        checker = K2SProxyChecker(
            domain=self.config.api_domain,
            timeout_sec=self.config.proxy_check_timeout_sec,
        )
        results = await checker.check_many(
            candidates,
            concurrency=concurrency or self.config.proxy_check_concurrency,
        )

        if save_cache:
            healthy = [
                CachedProxyEntry(endpoint=r.endpoint, latency_ms=r.latency_ms)
                for r in results
                if r.ok
            ]
            healthy.sort(key=lambda e: e.latency_ms if e.latency_ms is not None else 9999.0)
            self.cache.save(healthy)

        return results

    async def build_proxy_pool(
        self,
        *,
        static_proxies: list[str] | None = None,
        proxy_file: Path | None = None,
        sources: list[str] | None = None,
        use_cache: bool = True,
        include_direct: bool = True,
    ) -> ProxyPool:
        endpoints: list[ProxyEndpoint] = []
        latencies: dict[str, float] = {}

        if static_proxies:
            async with httpx.AsyncClient() as http:
                endpoints.extend(await StaticProvider(static_proxies).fetch(http))

        if proxy_file:
            async with httpx.AsyncClient() as http:
                endpoints.extend(await FileProvider(proxy_file).fetch(http))

        if sources:
            results = await self.refresh_proxies(sources=sources, save_cache=True)
            for r in results:
                if r.ok:
                    endpoints.append(r.endpoint)
                    if r.latency_ms is not None:
                        latencies[r.endpoint.uri] = r.latency_ms
        elif use_cache and not static_proxies and not proxy_file:
            for entry in self.cache.load():
                endpoints.append(entry.endpoint)
                if entry.latency_ms is not None:
                    latencies[entry.endpoint.uri] = entry.latency_ms

        return ProxyPool(
            endpoints,
            include_direct=include_direct,
            initial_latencies=latencies,
        )

    async def _acquire_download_urls(
        self,
        client: K2SClient,
        file_id: str,
        *,
        proxy_pool: ProxyPool,
        prompter: CaptchaPrompter,
        desired_count: int,
        max_wait_sec: int,
        reporter: ProgressReporter,
    ) -> list[str]:
        # Authenticated / Premium fast path
        if client.access_token:
            ticket = await client.get_url(file_id)
            if ticket.url:
                return [ticket.url]

        # Free download path: solve captcha once, then find an available proxy/direct channel
        challenge = await client.request_captcha()
        img_bytes = await client.fetch_captcha_image(challenge.captcha_url)
        answer = await prompter.solve(img_bytes, challenge)

        attempts = max(1, len(proxy_pool))
        for _ in range(attempts):
            async with proxy_pool.acquire() as lease:
                ep = lease.endpoint
                reporter.on_status(f"Requesting download slot via {ep.label}...")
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
                        if wait > max_wait_sec:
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

                if ticket.time_wait > max_wait_sec:
                    lease.mark_failure(cooldown_sec=float(ticket.time_wait))
                    continue

                if ticket.time_wait > 0:
                    reporter.on_status(f"[{ep.label}] Waiting {ticket.time_wait}s...")
                    await asyncio.sleep(ticket.time_wait)

                if not ticket.free_download_key:
                    lease.mark_failure()
                    continue

                urls: list[str] = []
                for _i in range(max(1, desired_count)):
                    try:
                        t2 = await client.get_url(
                            file_id,
                            free_download_key=ticket.free_download_key,
                            proxy=ep,
                        )
                        if t2.url:
                            urls.append(t2.url)
                    except InvalidFreeKeyError:
                        # Server enforces single-use free_download_key; keep whatever URLs we got
                        break
                    except Exception:
                        break

                if urls:
                    lease.mark_success()
                    return urls
                lease.mark_failure()

        raise NoWorkingProxyError("Failed to obtain a free download URL from any channel.")

    async def download(
        self,
        url_or_id: str,
        *,
        output: Path | None = None,
        static_proxies: list[str] | None = None,
        proxy_file: Path | None = None,
        sources: list[str] | None = None,
        include_direct: bool = True,
        concurrency: int | None = None,
        chunk_size: int | None = None,
        resume: bool = True,
        overwrite: bool = False,
        verify_ffmpeg: bool = False,
        max_wait_sec: int = 45,
        prompter: CaptchaPrompter,
        reporter: ProgressReporter,
    ) -> Path:
        file_id = extract_file_id(url_or_id)
        async with self._build_client() as client:
            infos = await client.get_files_info([file_id], extended_info=True)
            if not infos:
                raise FileNotAvailableError("File not found", error_code=42)
            info = infos[0]
            if not info.is_available:
                raise FileNotAvailableError(f"File {info.name!r} is unavailable", error_code=42)
            if not info.is_available_for_free and not client.access_token:
                raise PremiumOnlyError(
                    f"File {info.name!r} requires a Premium account.",
                    error_code=43,
                )

            pool = await self.build_proxy_pool(
                static_proxies=static_proxies,
                proxy_file=proxy_file,
                sources=sources,
                include_direct=include_direct,
            )
            workers = concurrency or self.config.default_concurrency
            urls = await self._acquire_download_urls(
                client,
                file_id,
                proxy_pool=pool,
                prompter=prompter,
                desired_count=workers,
                max_wait_sec=max_wait_sec,
                reporter=reporter,
            )

        target_path = resolve_output_path(output, info.name, overwrite=overwrite)
        engine = DownloadEngine(
            user_agent=self.config.user_agent,
            request_timeout_sec=self.config.request_timeout_sec,
            stall_timeout_sec=self.config.stall_timeout_sec,
            reporter=reporter,
        )
        final_path = await engine.download(
            file_id=file_id,
            urls=urls,
            target_path=target_path,
            proxy_pool=pool,
            concurrency=workers,
            chunk_size=chunk_size or self.config.default_chunk_size,
            resume=resume,
            expected_size=info.size,
            md5=info.md5,
        )
        verify_file(
            final_path,
            expected_size=info.size,
            expected_md5=info.md5,
            check_ffmpeg=verify_ffmpeg,
        )
        return final_path
