from __future__ import annotations

import asyncio
from pathlib import Path

import typer
from rich.table import Table

from ...api import extract_file_id
from ...app import ProxyManager
from ...config import load_config
from ...errors import InvalidURLError
from ...logging_setup import setup_logging
from ...proxy import ProxyCache, list_sources, source_names
from ..formatters import console, err_console
from ..progress import make_proxy_check_progress

proxy_app = typer.Typer(help="Manage and validate online proxy sources.", no_args_is_help=True)


@proxy_app.command("sources")
def proxy_sources() -> None:
    """List auto-discovered proxy sources."""
    sources = list_sources()
    if not sources:
        console.print("No proxy sources found.")
        return

    table = Table(title="Available Proxy Sources")
    table.add_column("Name", style="cyan")
    table.add_column("Description")
    for cls in sources:
        table.add_row(cls.name, cls.description)
    console.print(table)


@proxy_app.command("check")
def proxy_check(
    source: list[str] = typer.Option(
        ["proxyscrape"],
        "--source",
        "-s",
        help=f"Proxy source name ({', '.join(source_names())}).",
    ),
    cached: bool = typer.Option(
        False,
        "--cached",
        help="Quickly recheck only cached proxies without fetching online sources.",
    ),
    target_healthy: int = typer.Option(
        0,
        "--target-healthy",
        "-n",
        help="Stop early once N healthy proxies are found (0 = check all).",
    ),
    file_id: str | None = typer.Option(
        None,
        "--file-id",
        help="Verify download eligibility for a K2S URL or file ID (filters errorCode 42).",
    ),
    concurrency: int = typer.Option(50, "--concurrency", "-c", help="Max concurrent checks."),
    no_save: bool = typer.Option(False, "--no-save", help="Do not update local proxy cache."),
    config_file: Path | None = typer.Option(None, "--config", help="Path to config.toml."),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Write debug logs to file."),
    log_file: Path | None = typer.Option(None, "--log-file", help="Custom debug log file path."),
) -> None:
    """Fetch and validate proxies against k2s.cc/api/v2/test (or getUrl with --file-id)."""
    log_path = setup_logging(verbose=verbose, log_file=log_file)
    if log_path is not None:
        console.print(f"[dim]Debug log: {log_path}[/dim]")
    cfg = load_config(config_file)
    manager = ProxyManager(cfg)
    limit = target_healthy if target_healthy > 0 else None
    resolved_file_id: str | None = None
    if file_id:
        try:
            resolved_file_id = extract_file_id(file_id)
        except InvalidURLError as exc:
            err_console.print(f"[red]Error:[/red] {exc}")
            raise typer.Exit(2) from exc

    try:
        with make_proxy_check_progress(console) as progress:
            task_id = progress.add_task("Preparing...", total=None)

            def _on_status(msg: str) -> None:
                progress.console.print(f"[dim]{msg}[/dim]")

            def _on_progress(checked: int, total: int, healthy: int) -> None:
                progress.update(
                    task_id,
                    description=f"Checking proxies (healthy: {healthy})",
                    total=total,
                    completed=checked,
                )

            if cached:
                results = asyncio.run(
                    manager.recheck_cached(
                        concurrency=concurrency,
                        probe_file_id=resolved_file_id,
                        save_cache=not no_save,
                        on_status=_on_status,
                        on_progress=_on_progress,
                    )
                )
            else:
                results = asyncio.run(
                    manager.refresh(
                        sources=source,
                        concurrency=concurrency,
                        target_healthy=limit,
                        probe_file_id=resolved_file_id,
                        save_cache=not no_save,
                        on_status=_on_status,
                        on_progress=_on_progress,
                    )
                )
    except ValueError as exc:
        err_console.print(f"[red]Error:[/red] {exc}")
        raise typer.Exit(2) from exc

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
