from __future__ import annotations

import asyncio
from pathlib import Path

import typer

from ...app import build_k2s_client
from ...auth import TokenStore
from ...config import load_config
from ...errors import K2SCLIError
from ..formatters import console, err_console

auth_app = typer.Typer(help="Manage optional Keep2Share access token.", no_args_is_help=True)


@auth_app.command("status")
def auth_status(
    config_file: Path | None = typer.Option(None, "--config", help="Path to config.toml."),
) -> None:
    """Show current authentication status."""
    cfg = load_config(config_file)
    token = TokenStore(cfg).load()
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

    async def _do_login() -> str:
        async with build_k2s_client(cfg) as client:
            return await client.login(username, password)

    try:
        token = asyncio.run(_do_login())
    except K2SCLIError as exc:
        err_console.print(f"[red]Login failed:[/red] {exc}")
        raise typer.Exit(1) from exc

    TokenStore(cfg).save(token)
    console.print(f"[green]Token saved to[/green] {cfg.auth_file}")


@auth_app.command("logout")
def auth_logout(
    config_file: Path | None = typer.Option(None, "--config", help="Path to config.toml."),
) -> None:
    """Remove saved Keep2Share access token."""
    cfg = load_config(config_file)
    if TokenStore(cfg).clear():
        console.print("Saved token removed.")
    else:
        console.print("No saved token found.")
