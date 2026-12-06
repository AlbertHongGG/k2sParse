from __future__ import annotations

from rich.console import Console
from rich.progress import (
    BarColumn,
    DownloadColumn,
    Progress,
    TaskID,
    TextColumn,
    TimeRemainingColumn,
    TransferSpeedColumn,
)


class RichProgressReporter:
    """Rich terminal progress bar adapter implementing ProgressReporter."""

    def __init__(self, console: Console | None = None) -> None:
        self.console = console or Console()
        self._progress: Progress | None = None
        self._task_id: TaskID | None = None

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

    def on_start(self, total_bytes: int, chunks_total: int, resumed_bytes: int = 0) -> None:
        if self._progress is None:
            return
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
