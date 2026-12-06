from __future__ import annotations

from rich.console import Console
from rich.markup import escape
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
from rich.status import Status


class RichProgressReporter:
    """Two-layer Rich progress UI: single-line live status + total & active-part bars."""

    def __init__(self, console: Console | None = None) -> None:
        self.console = console or Console()
        self._progress: Progress | None = None
        self._status: Status | None = None
        self._main_task_id: TaskID | None = None
        self._check_task_id: TaskID | None = None
        self._chunk_tasks: dict[int, TaskID] = {}
        self._chunks_total: int = 0
        self._chunks_done: int = 0

    def __enter__(self) -> RichProgressReporter:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self._stop_status()
        self._stop_progress()

    def _stop_status(self) -> None:
        if self._status is not None:
            self._status.stop()
            self._status = None

    def _ensure_progress(self) -> Progress:
        self._stop_status()
        if self._progress is None:
            self._progress = Progress(
                TextColumn("{task.description}"),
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
            self._main_task_id = None
            self._check_task_id = None
            self._chunk_tasks.clear()

    def on_live_status(self, message: str) -> None:
        if not message:
            self._stop_status()
            return
        safe = escape(message)
        if self._status is None:
            self._status = self.console.status(f"[cyan]{safe}[/cyan]")
            self._status.start()
        else:
            self._status.update(f"[cyan]{safe}[/cyan]")

    def on_status(self, message: str) -> None:
        self._stop_status()
        if self._main_task_id is None and self._check_task_id is not None:
            self._stop_progress()
        safe = escape(message)
        if self._progress is not None:
            self._progress.console.print(f"[dim]{safe}[/dim]")
        else:
            self.console.print(f"[dim]{safe}[/dim]")

    def on_check_progress(self, checked: int, total: int, healthy: int) -> None:
        progress = self._ensure_progress()
        desc = f"[bold cyan]Checking proxies ({checked}/{total}, healthy: {healthy})[/bold cyan]"
        if self._check_task_id is None:
            self._check_task_id = progress.add_task(desc, total=total, completed=checked)
        else:
            progress.update(
                self._check_task_id,
                description=desc,
                total=total,
                completed=checked,
            )

    def _main_description(self) -> str:
        return f"[bold blue]Total [{self._chunks_done}/{self._chunks_total} Parts][/bold blue]"

    def on_start(
        self,
        total_bytes: int,
        chunks_total: int,
        resumed_bytes: int = 0,
        resumed_chunks: int = 0,
    ) -> None:
        progress = self._ensure_progress()
        if self._check_task_id is not None:
            progress.update(self._check_task_id, visible=False)
        self._chunks_total = chunks_total
        self._chunks_done = resumed_chunks
        self._main_task_id = progress.add_task(
            self._main_description(),
            total=total_bytes if total_bytes > 0 else None,
            completed=resumed_bytes,
        )

    def on_advance(self, bytes_delta: int, chunks_done_delta: int = 0) -> None:
        if self._progress is None or self._main_task_id is None:
            return
        if chunks_done_delta:
            self._chunks_done += chunks_done_delta
            self._progress.update(
                self._main_task_id,
                description=self._main_description(),
                advance=bytes_delta,
            )
        elif bytes_delta != 0:
            self._progress.update(self._main_task_id, advance=bytes_delta)

    def on_chunk_start(
        self,
        chunk_index: int,
        total_bytes: int,
        proxy_label: str,
        resumed_bytes: int = 0,
    ) -> None:
        if self._progress is None:
            return
        old_tid = self._chunk_tasks.pop(chunk_index, None)
        if old_tid is not None:
            self._progress.remove_task(old_tid)
        desc = f"  [dim]Part {chunk_index + 1:02d}[/dim] [green]({escape(proxy_label)})[/green]"
        tid = self._progress.add_task(desc, total=total_bytes, completed=resumed_bytes)
        self._chunk_tasks[chunk_index] = tid

    def on_chunk_advance(self, chunk_index: int, bytes_delta: int) -> None:
        if self._progress is None or bytes_delta == 0:
            return
        tid = self._chunk_tasks.get(chunk_index)
        if tid is not None:
            self._progress.update(tid, advance=bytes_delta)

    def on_chunk_finish(self, chunk_index: int, ok: bool) -> None:
        if self._progress is None:
            return
        tid = self._chunk_tasks.pop(chunk_index, None)
        if tid is not None:
            self._progress.remove_task(tid)


def make_proxy_check_progress(console: Console) -> Progress:
    return Progress(
        TextColumn("[bold cyan]{task.description}"),
        BarColumn(),
        MofNCompleteColumn(),
        TimeRemainingColumn(),
        console=console,
    )
