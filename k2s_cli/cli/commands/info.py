from __future__ import annotations

import asyncio
import json
from dataclasses import asdict
from pathlib import Path

import typer
from rich.table import Table

from ...app import fetch_file_info
from ...config import load_config
from ...errors import K2SCLIError
from ..formatters import configure_logging, console, err_console, human_bytes


def info(
    url: str = typer.Argument(..., help="K2S file URL or file ID."),
    as_json: bool = typer.Option(False, "--json", help="Output raw JSON."),
    config_file: Path | None = typer.Option(None, "--config", help="Path to config.toml."),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable debug logging."),
) -> None:
    """Inspect file metadata from Keep2Share API v2."""
    configure_logging(verbose)
    cfg = load_config(config_file)
    try:
        file_info = asyncio.run(fetch_file_info(cfg, url))
    except K2SCLIError as exc:
        err_console.print(f"[red]Error:[/red] {exc}")
        raise typer.Exit(1) from exc

    if as_json:
        typer.echo(json.dumps(asdict(file_info), indent=2))
        return

    table = Table(title="Keep2Share File Info", show_header=False)
    table.add_row("File ID", file_info.file_id)
    table.add_row("Name", file_info.name)
    table.add_row("Size", f"{human_bytes(file_info.size)} ({file_info.size} bytes)")
    table.add_row("Available", "Yes" if file_info.is_available else "No")
    table.add_row("Free Download", "Yes" if file_info.is_available_for_free else "Premium Only")
    table.add_row("MD5", file_info.md5 or "-")
    console.print(table)
