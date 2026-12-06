from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Protocol

from rich.console import Console

from ..models import CaptchaChallenge


class CaptchaPrompter(Protocol):
    async def solve(
        self,
        image_bytes: bytes,
        challenge: CaptchaChallenge,
        *,
        channel_label: str = "",
    ) -> str: ...


def _open_image_viewer(path: Path) -> None:
    try:
        if os.name == "nt":
            os.startfile(str(path))  # type: ignore[attr-defined]
        elif sys.platform == "darwin":
            subprocess.Popen(["open", str(path)])
        else:
            subprocess.Popen(["xdg-open", str(path)])
    except OSError:
        pass


class TerminalCaptchaPrompter:
    """Saves captcha PNG to a temporary file, optionally opens it, and prompts on stdin."""

    def __init__(self, *, open_viewer: bool = True, console: Console | None = None) -> None:
        self.open_viewer = open_viewer
        self.console = console or Console()

    async def solve(
        self,
        image_bytes: bytes,
        challenge: CaptchaChallenge,
        *,
        channel_label: str = "",
    ) -> str:
        with tempfile.NamedTemporaryFile(
            prefix="k2s_captcha_",
            suffix=".png",
            delete=False,
        ) as tmp:
            tmp.write(image_bytes)
            tmp_path = Path(tmp.name)

        try:
            self.console.print(f"[yellow]Captcha image saved to:[/yellow] {tmp_path}")
            if self.open_viewer:
                _open_image_viewer(tmp_path)
            prefix = f"[{channel_label}] " if channel_label else ""
            prompt = f"{prefix}Enter captcha text (leave blank to skip): "
            answer = await asyncio.to_thread(input, prompt)
            return answer.strip()
        finally:
            tmp_path.unlink(missing_ok=True)
