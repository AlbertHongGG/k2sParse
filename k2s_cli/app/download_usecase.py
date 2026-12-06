from __future__ import annotations

import math
from pathlib import Path

from ..api import K2SClient, extract_file_id
from ..auth import TokenStore
from ..captcha import CaptchaPrompter
from ..config import AppConfig
from ..errors import FileNotAvailableError, PremiumOnlyError
from ..models import FileInfo
from ..proxy import CheckProgressCallback
from ..transfer import DownloadEngine, ProgressReporter, resolve_output_path, verify_file
from .proxy_manager import ProxyManager
from .url_resolver import DownloadUrlResolver


def build_k2s_client(config: AppConfig) -> K2SClient:
    return K2SClient(
        domain=config.api_domain,
        timeout_sec=config.request_timeout_sec,
        user_agent=config.user_agent,
        access_token=TokenStore(config).load(),
    )


async def fetch_file_info(config: AppConfig, url_or_id: str) -> FileInfo:
    file_id = extract_file_id(url_or_id)
    async with build_k2s_client(config) as client:
        infos = await client.get_files_info([file_id], extended_info=True)
    if not infos:
        raise FileNotAvailableError("File not found", error_code=42)
    return infos[0]


class DownloadUseCase:
    """Orchestrates metadata check, proxy pool setup, URL resolution, download, and verify."""

    def __init__(self, config: AppConfig) -> None:
        self.config = config
        self.proxy_manager = ProxyManager(config)

    async def execute(
        self,
        url_or_id: str,
        *,
        output: Path | None = None,
        sources: list[str] | None = None,
        refresh_proxies: bool = False,
        include_direct: bool = True,
        concurrency: int | None = None,
        chunk_size: int | None = None,
        resume: bool = True,
        overwrite: bool = False,
        verify_ffmpeg: bool = False,
        max_wait_sec: int = 45,
        prompter: CaptchaPrompter,
        reporter: ProgressReporter,
        on_check_progress: CheckProgressCallback | None = None,
    ) -> Path:
        file_id = extract_file_id(url_or_id)
        async with build_k2s_client(self.config) as client:
            reporter.on_status(f"Fetching file metadata for {file_id}...")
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

            workers = concurrency or self.config.default_concurrency
            pool = await self.proxy_manager.build_pool(
                sources=sources,
                refresh=refresh_proxies,
                include_direct=include_direct,
                target_healthy=max(workers * 2, 20),
                min_healthy=max(4, math.ceil(workers * 0.75)),
                probe_file_id=file_id,
                on_status=reporter.on_status,
                on_progress=on_check_progress,
            )
            resolver = DownloadUrlResolver(max_wait_sec=max_wait_sec)
            urls = await resolver.resolve(
                client,
                file_id,
                proxy_pool=pool,
                prompter=prompter,
                desired_count=workers,
                reporter=reporter,
            )

        target_path = resolve_output_path(output, info.name, overwrite=overwrite)
        engine = DownloadEngine(
            user_agent=self.config.user_agent,
            request_timeout_sec=self.config.request_timeout_sec,
            stall_timeout_sec=self.config.stall_timeout_sec,
            min_speed_bps=self.config.min_speed_bps,
            speed_grace_sec=self.config.speed_grace_sec,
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
