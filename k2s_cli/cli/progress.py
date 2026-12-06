from __future__ import annotations

from rich.console import Console
from rich.progress import (
    BarColumn,
    DownloadColumn,
    MofNCompleteColumn,
    Progress,
    TaskID,
    TextColumn,
    TimeRemainingColumn,
    TransferSpeedColumn,
)


class RichProgressReporter:
    """Rich terminal progress bar adapter with lazy Live start so stdin prompts never flicker."""

    def __init__(self, console: Console | None = None) -> None:
        self.console = console or Console()
        self._progress: Progress | None = None
        self._task_id: TaskID | None = None
        self._check_task_id: TaskID | None = None

    def __enter__(self) -> RichProgressReporter:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self._stop_progress()

    def _ensure_started(self) -> Progress:
        if self._progress is None:
            self._progress = Progress(
                TextColumn("[bold blue]{task.description}"),
                BarColumn(),
                "[progress.percentage]{task.percentage:>3.1f}%",
                DownloadColumn(),
                TransferSpeedColumn(),
                TimeRemainingColumn(),
                console=self.console,
            )
            self._progress.__enter__()
        return self._progress

    def _stop_progress(self) -> None:
        if self._progress is not None:
            self._progress.__exit__(None, None, None)
            self._progress = None
            self._task_id = None
            self._check_task_id = None

    def on_check_progress(self, checked: int, total: int, healthy: int) -> None:
        progress = self._ensure_started()
        desc = f"Checking proxies ({checked}/{total}, healthy: {healthy})"
        if self._check_task_id is None:
            self._check_task_id = progress.add_task(desc, total=total, completed=checked)
        else:
            progress.update(
                self._check_task_id,
                description=desc,
                total=total,
                completed=checked,
            )

    def finish_check_progress(self) -> None:
        """Stop proxy-check Live rendering before interactive captcha prompts."""
        if self._check_task_id is not None and self._task_id is None:
            self._stop_progress()

    def on_start(self, total_bytes: int, chunks_total: int, resumed_bytes: int = 0) -> None:
        progress = self._ensure_started()
        if self._check_task_id is not None:
            progress.update(self._check_task_id, visible=False)
        self._task_id = progress.add_task(
            f"Downloading ({chunks_total} parts)",
            total=total_bytes if total_bytes > 0 else None,
            completed=resumed_bytes,
        )

    def on_advance(self, bytes_delta: int, chunks_done_delta: int = 0) -> None:
        if self._progress is not None and self._task_id is not None and bytes_delta != 0:
            self._progress.update(self._task_id, advance=bytes_delta)

    def on_status(self, message: str) -> None:
        # Ensure Live is stopped before any pre-download status/captcha prompts.
        if self._task_id is None and self._check_task_id is not None:
            self._stop_progress()
        if self._progress is not None:
            self._progress.console.print(f"[dim]{message}[/dim]")
        else:
            self.console.print(f"[dim]{message}[/dim]")


def make_proxy_check_progress(console: Console) -> Progress:
    return Progress(
        TextColumn("[bold cyan]{task.description}"),
        BarColumn(),
        MofNCompleteColumn(),
        TimeRemainingColumn(),
        console=console,
    )
