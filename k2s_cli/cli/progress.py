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
    """Rich terminal progress bar adapter implementing ProgressReporter + proxy check progress."""

    def __init__(self, console: Console | None = None) -> None:
        self.console = console or Console()
        self._progress: Progress | None = None
        self._task_id: TaskID | None = None
        self._check_task_id: TaskID | None = None

    def __enter__(self) -> RichProgressReporter:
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
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        if self._progress is not None:
            self._progress.__exit__(exc_type, exc_val, exc_tb)
            self._progress = None

    def on_check_progress(self, checked: int, total: int, healthy: int) -> None:
        if self._progress is None:
            return
        desc = f"Checking proxies ({checked}/{total}, healthy: {healthy})"
        if self._check_task_id is None:
            self._check_task_id = self._progress.add_task(desc, total=total, completed=checked)
        else:
            self._progress.update(
                self._check_task_id,
                description=desc,
                total=total,
                completed=checked,
            )

    def on_start(self, total_bytes: int, chunks_total: int, resumed_bytes: int = 0) -> None:
        if self._progress is None:
            return
        if self._check_task_id is not None:
            self._progress.update(self._check_task_id, visible=False)
        self._task_id = self._progress.add_task(
            f"Downloading ({chunks_total} parts)",
            total=total_bytes if total_bytes > 0 else None,
            completed=resumed_bytes,
        )

    def on_advance(self, bytes_delta: int, chunks_done_delta: int = 0) -> None:
        if self._progress is not None and self._task_id is not None and bytes_delta != 0:
            self._progress.update(self._task_id, advance=bytes_delta)

    def on_status(self, message: str) -> None:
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
