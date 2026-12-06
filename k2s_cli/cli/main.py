from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import asdict
from pathlib import Path

import typer
from rich.console import Console
from rich.table import Table

from ..app.service import K2SService, clear_token, load_saved_token, save_token
from ..captcha import TerminalCaptchaPrompter
from ..config import load_config
from ..errors import K2SCLIError
from ..proxy import PROVIDER_NAMES, ProxyCache
from ..transfer import parse_size
from .progress import RichProgressReporter

app = typer.Typer(
    name="k2s",
    help="Modern async CLI downloader for Keep2Share (k2s.cc) with decoupled proxy pool.",
    no_args_is_help=True,
)
proxy_app = typer.Typer(help="Manage and validate proxy sources.", no_args_is_help=True)
auth_app = typer.Typer(help="Manage optional Keep2Share access token.", no_args_is_help=True)
app.add_typer(proxy_app, name="proxy")
app.add_typer(auth_app, name="auth")

console = Console()
err_console = Console(stderr=True)


def _configure_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else logging.WARNING
    logging.basicConfig(level=level, format="%(levelname)s %(name)s: %(message)s")


def _human_bytes(num: int) -> str:
    value = float(num)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024.0:
            return f"{value:.2f} {unit}"
        value /= 1024.0
    return f"{value:.2f} PiB"


@app.command()
def info(
    url: str = typer.Argument(..., help="K2S file URL or file ID."),
    as_json: bool = typer.Option(False, "--json", help="Output raw JSON."),
    config_file: Path | None = typer.Option(None, "--config", help="Path to config.toml."),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging."),
) -> None:
    """Inspect file metadata from Keep2Share API v2."""
    _configure_logging(verbose)
    cfg = load_config(config_file)
    service = K2SService(cfg)
    try:
        file_info = asyncio.run(service.get_info(url))
    except K2SCLIError as exc:
        err_console.print(f"[red]Error:[/red] {exc}")
        raise typer.Exit(1) from exc

    if as_json:
        typer.echo(json.dumps(asdict(file_info), indent=2))
        return

    table = Table(title="Keep2Share File Info", show_header=False)
    table.add_row("File ID", file_info.file_id)
    table.add_row("Name", file_info.name)
    table.add_row("Size", f"{_human_bytes(file_info.size)} ({file_info.size} bytes)")
    table.add_row("Available", "Yes" if file_info.is_available else "No")
    table.add_row("Free Download", "Yes" if file_info.is_available_for_free else "Premium Only")
    table.add_row("MD5", file_info.md5 or "-")
    console.print(table)


@proxy_app.command("sources")
def proxy_sources() -> None:
    """List built-in proxy provider names."""
    for name in PROVIDER_NAMES:
        typer.echo(name)


@proxy_app.command("check")
def proxy_check(
    source: list[str] = typer.Option(
        ["proxyscrape"],
        "--source",
        "-s",
        help=f"Built-in proxy source ({', '.join(PROVIDER_NAMES)}).",
    ),
    proxy_file: Path | None = typer.Option(None, "--proxy-file", help="Custom proxy list file."),
    proxy: list[str] = typer.Option([], "--proxy", "-p", help="Explicit proxy URI(s)."),
    concurrency: int = typer.Option(50, "--concurrency", "-c", help="Max concurrent checks."),
    no_save: bool = typer.Option(False, "--no-save", help="Do not update local proxy cache."),
    config_file: Path | None = typer.Option(None, "--config", help="Path to config.toml."),
) -> None:
    """Fetch and validate proxies against k2s.cc/api/v2/test."""
    cfg = load_config(config_file)
    service = K2SService(cfg)
    with console.status("Fetching and checking proxies..."):
        results = asyncio.run(
            service.refresh_proxies(
                sources=source if not (proxy_file or proxy) else [],
                proxy_file=proxy_file,
                static_proxies=proxy,
                concurrency=concurrency,
                save_cache=not no_save,
            )
        )

    ok_list = sorted(
        (r for r in results if r.ok),
        key=lambda r: r.latency_ms if r.latency_ms is not None else 9999.0,
    )
    console.print(
        f"Checked [bold]{len(results)}[/bold] proxies; [green]{len(ok_list)}[/green] healthy."
    )
    if ok_list:
        table = Table(title="Top Healthy Proxies")
        table.add_column("URI")
        table.add_column("Source")
        table.add_column("Latency (ms)", justify="right")
        for r in ok_list[:20]:
            lat = f"{r.latency_ms:.1f}" if r.latency_ms is not None else "-"
            table.add_row(r.endpoint.uri, r.endpoint.source, lat)
        console.print(table)


@proxy_app.command("list")
def proxy_list(
    config_file: Path | None = typer.Option(None, "--config", help="Path to config.toml."),
) -> None:
    """Show cached healthy proxies."""
    cfg = load_config(config_file)
    entries = ProxyCache(cfg.proxy_cache_file, ttl_sec=cfg.proxy_cache_ttl_sec).load(
        ignore_ttl=True
    )
    if not entries:
        console.print("Proxy cache is empty.")
        return
    table = Table(title=f"Cached Proxies ({cfg.proxy_cache_file})")
    table.add_column("URI")
    table.add_column("Source")
    table.add_column("Latency (ms)", justify="right")
    for e in entries:
        lat = f"{e.latency_ms:.1f}" if e.latency_ms is not None else "-"
        table.add_row(e.endpoint.uri, e.endpoint.source, lat)
    console.print(table)


@auth_app.command("status")
def auth_status(
    config_file: Path | None = typer.Option(None, "--config", help="Path to config.toml."),
) -> None:
    """Show current authentication status."""
    cfg = load_config(config_file)
    token = load_saved_token(cfg)
    if token:
        console.print(f"[green]Authenticated[/green] (token length: {len(token)})")
    else:
        console.print("[yellow]Not authenticated[/yellow] (free download mode)")


@auth_app.command("login")
def auth_login(
    username: str = typer.Option(..., prompt=True),
    password: str = typer.Option(..., prompt=True, hide_input=True),
    config_file: Path | None = typer.Option(None, "--config", help="Path to config.toml."),
) -> None:
    """Authenticate with Keep2Share credentials and save access token."""
    cfg = load_config(config_file)
    service = K2SService(cfg)

    async def _do_login() -> str:
        async with service._build_client() as client:
            return await client.login(username, password)

    try:
        token = asyncio.run(_do_login())
    except K2SCLIError as exc:
        err_console.print(f"[red]Login failed:[/red] {exc}")
        raise typer.Exit(1) from exc

    save_token(cfg, token)
    console.print(f"[green]Token saved to[/green] {cfg.auth_file}")


@auth_app.command("logout")
def auth_logout(
    config_file: Path | None = typer.Option(None, "--config", help="Path to config.toml."),
) -> None:
    """Remove saved Keep2Share access token."""
    cfg = load_config(config_file)
    if clear_token(cfg):
        console.print("Saved token removed.")
    else:
        console.print("No saved token found.")


@app.command()
def download(
    url: str = typer.Argument(..., help="K2S file URL or file ID."),
    output: Path | None = typer.Option(None, "--output", "-o", help="Output file or directory."),
    proxy: list[str] = typer.Option([], "--proxy", "-p", help="Explicit proxy URI(s)."),
    proxy_file: Path | None = typer.Option(None, "--proxy-file", help="Path to proxy list file."),
    proxy_source: list[str] = typer.Option(
        [], "--proxy-source", help="Fetch fresh proxies from source."
    ),
    no_direct: bool = typer.Option(
        False, "--no-direct", help="Disable direct connection fallback."
    ),
    concurrency: int | None = typer.Option(
        None, "--concurrency", "-c", help="Concurrent connections."
    ),
    chunk_size: str = typer.Option("16M", "--chunk-size", help="Chunk size (e.g. 8M, 16M)."),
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
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging."),
) -> None:
    """Download a file from Keep2Share."""
    _configure_logging(verbose)
    cfg = load_config(config_file)
    try:
        parsed_chunk = parse_size(chunk_size)
    except ValueError as exc:
        err_console.print(f"[red]Error:[/red] {exc}")
        raise typer.Exit(2) from exc

    service = K2SService(cfg)
    prompter = TerminalCaptchaPrompter(open_viewer=open_captcha, console=console)

    try:
        with RichProgressReporter(console=console) as reporter:
            final_path = asyncio.run(
                service.download(
                    url,
                    output=output,
                    static_proxies=proxy,
                    proxy_file=proxy_file,
                    sources=proxy_source,
                    include_direct=not no_direct,
                    concurrency=concurrency,
                    chunk_size=parsed_chunk,
                    resume=resume,
                    overwrite=overwrite,
                    verify_ffmpeg=verify_ffmpeg,
                    max_wait_sec=max_wait,
                    prompter=prompter,
                    reporter=reporter,
                )
            )
        console.print(f"[green]Downloaded:[/green] {final_path}")
    except K2SCLIError as exc:
        err_console.print(f"[red]Error:[/red] {exc}")
        raise typer.Exit(1) from exc
