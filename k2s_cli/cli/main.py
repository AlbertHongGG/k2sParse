from __future__ import annotations

import typer

from .commands import auth_app, download_cmd, info_cmd, proxy_app

app = typer.Typer(
    name="k2s",
    help="Modern async CLI downloader for Keep2Share (k2s.cc) with decoupled proxy pool.",
    no_args_is_help=True,
)
app.command(name="info")(info_cmd)
app.command(name="download")(download_cmd)
app.add_typer(proxy_app, name="proxy")
app.add_typer(auth_app, name="auth")
