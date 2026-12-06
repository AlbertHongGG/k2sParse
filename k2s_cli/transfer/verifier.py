from __future__ import annotations

import hashlib
import os
import subprocess
from pathlib import Path
from shutil import which

from ..errors import ChecksumMismatchError

MEDIA_EXTENSIONS = {
    ".mp4",
    ".mkv",
    ".mov",
    ".avi",
    ".flv",
    ".wmv",
    ".webm",
    ".mpg",
    ".mpeg",
    ".m4v",
    ".mp3",
    ".aac",
    ".wav",
    ".flac",
    ".ogg",
}


def compute_md5(path: Path) -> str:
    digest = hashlib.md5()
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def verify_file(
    path: Path,
    *,
    expected_size: int | None = None,
    expected_md5: str | None = None,
    check_ffmpeg: bool = False,
) -> None:
    if not path.exists():
        raise ChecksumMismatchError(f"Output file missing: {path}")

    actual_size = path.stat().st_size
    if expected_size is not None and expected_size > 0 and actual_size != expected_size:
        raise ChecksumMismatchError(
            f"Size mismatch for {path.name}: expected {expected_size}, got {actual_size}"
        )

    if expected_md5:
        actual_md5 = compute_md5(path)
        if actual_md5.lower() != expected_md5.lower():
            raise ChecksumMismatchError(
                f"MD5 mismatch for {path.name}: expected {expected_md5}, got {actual_md5}"
            )

    if check_ffmpeg and path.suffix.lower() in MEDIA_EXTENSIONS and which("ffmpeg"):
        result = subprocess.run(
            ["ffmpeg", "-i", str(path), "-c", "copy", "-f", "null", os.devnull, "-v", "warning"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            check=False,
        )
        if result.returncode != 0 or result.stdout:
            raise ChecksumMismatchError(f"ffmpeg integrity check failed for {path.name}")
