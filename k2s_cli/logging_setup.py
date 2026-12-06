from __future__ import annotations

import logging
from pathlib import Path

_NOISY_LOGGERS = ("httpx", "httpcore", "hpack", "asyncio", "urllib3")


def setup_logging(
    *,
    verbose: bool = False,
    log_file: Path | None = None,
) -> Path | None:
    """Configure structured file logging for k2s_cli without interfering with Rich UI."""
    root_pkg = logging.getLogger("k2s_cli")
    for handler in list(root_pkg.handlers):
        root_pkg.removeHandler(handler)
        handler.close()

    if not verbose and log_file is None:
        root_pkg.setLevel(logging.WARNING)
        return None

    target = log_file or Path("k2s_debug.log")
    target.parent.mkdir(parents=True, exist_ok=True)

    handler = logging.FileHandler(target, mode="w", encoding="utf-8")
    handler.setLevel(logging.DEBUG)
    handler.setFormatter(
        logging.Formatter(
            fmt="%(asctime)s.%(msecs)03d | %(levelname)-5s | %(name)s | %(message)s",
            datefmt="%H:%M:%S",
        )
    )

    root_pkg.setLevel(logging.DEBUG)
    root_pkg.propagate = False
    root_pkg.addHandler(handler)

    for noisy in _NOISY_LOGGERS:
        logging.getLogger(noisy).setLevel(logging.WARNING)

    return target
