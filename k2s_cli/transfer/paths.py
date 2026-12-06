from __future__ import annotations

import re
from pathlib import Path

_ILLEGAL_CHARS = re.compile(r'[<>:"/\\|?*\x00-\x1f]')


def sanitize_filename(name: str) -> str:
    base = Path(name).name
    cleaned = _ILLEGAL_CHARS.sub("_", base).strip(". ")
    return cleaned or "download.bin"


def resolve_output_path(
    output: Path | None,
    original_name: str,
    *,
    overwrite: bool = False,
) -> Path:
    safe_name = sanitize_filename(original_name)
    if output is None:
        target = Path.cwd() / safe_name
    elif (output.exists() and output.is_dir()) or str(output).endswith(("/", "\\")):
        target = output / safe_name
    else:
        target = output

    if overwrite or not target.exists():
        return target

    stem = target.stem
    suffix = target.suffix
    counter = 1
    while True:
        candidate = target.with_name(f"{stem} ({counter}){suffix}")
        if not candidate.exists():
            return candidate
        counter += 1
