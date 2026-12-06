from __future__ import annotations

import asyncio
from pathlib import Path

import typer

from ...app import DownloadUseCase
from ...captcha import TerminalCaptchaPrompter
from ...config import load_config
from ...errors import K2SCLIError
from ...logging_setup import setup_logging
from ...proxy import source_names
from ...transfer import parse_size
from ..formatters import console, err_console
from ..progress import RichProgressReporter


def download(
    url: str = typer.Argument(..., help="K2S file URL or file ID."),
    output: Path | None = typer.Option(None, "--output", "-o", help="Output file or directory."),
    proxy_source: list[str] = typer.Option(
        [],
        "--proxy-source",
        help=f"Online proxy source when cache is missing/refreshed ({', '.join(source_names())}).",
    ),
    refresh_proxies: bool = typer.Option(
        False,
        "--refresh-proxies",
        help="Force re-fetching and checking online proxy sources instead of using cache.",
    ),
    no_direct: bool = typer.Option(
        False, "--no-direct", help="Disable direct connection fallback."
    ),
    concurrency: int | None = typer.Option(
        None, "--concurrency", "-c", help="Concurrent connections."
    ),
    chunk_size: str = typer.Option("4M", "--chunk-size", help="Chunk size (e.g. 4M, 8M, 16M)."),
    resume: bool = typer.Option(
        True, "--resume/--no-resume", help="Resume partial download if present."
    ),
    overwrite: bool = typer.Option(
        False, "--overwrite", help="Overwrite existing destination file."
    ),
    verify_ffmpeg: bool = typer.Option(
        False, "--verify-ffmpeg", help="Verify media files via ffmpeg."
    ),
    open_captcha: bool = typer.Option(
        True,
        "--open-captcha/--no-open-captcha",
        help="Auto-open captcha PNG in default viewer.",
    ),
    max_wait: int = typer.Option(45, "--max-wait", help="Max cooldown seconds to wait per IP."),
    config_file: Path | None = typer.Option(None, "--config", help="Path to config.toml."),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Write debug logs to file."),
    log_file: Path | None = typer.Option(None, "--log-file", help="Custom debug log file path."),
) -> None:
    """Download a file from Keep2Share."""
    log_path = setup_logging(verbose=verbose, log_file=log_file)
    if log_path is not None:
        console.print(f"[dim]Debug log: {log_path}[/dim]")
    cfg = load_config(config_file)
    try:
        parsed_chunk = parse_size(chunk_size)
    except ValueError as exc:
        err_console.print(f"[red]Error:[/red] {exc}")
        raise typer.Exit(2) from exc

    usecase = DownloadUseCase(cfg)
    prompter = TerminalCaptchaPrompter(open_viewer=open_captcha, console=console)

    try:
        with RichProgressReporter(console=console) as reporter:
            final_path = asyncio.run(
                usecase.execute(
                    url,
                    output=output,
                    sources=proxy_source,
                    refresh_proxies=refresh_proxies,
                    include_direct=not no_direct,
                    concurrency=concurrency,
                    chunk_size=parsed_chunk,
                    resume=resume,
                    overwrite=overwrite,
                    verify_ffmpeg=verify_ffmpeg,
                    max_wait_sec=max_wait,
                    prompter=prompter,
                    reporter=reporter,
                    on_check_progress=reporter.on_check_progress,
                )
            )
        console.print(f"[green]Downloaded:[/green] {final_path}")
    except K2SCLIError as exc:
        err_console.print(f"[red]Error:[/red] {exc}")
        raise typer.Exit(1) from exc
