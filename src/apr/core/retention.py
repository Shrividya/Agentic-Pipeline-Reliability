"""Cleanup of the batch files the pipeline writes.

The raw batch file holds unredacted data, including the columns the agent never sees, so it should not outlive
the run that needed it. Both helpers are best-effort: a cleanup problem must never fail a data run.
"""

from __future__ import annotations

import logging
import time
from pathlib import Path

log = logging.getLogger("apr.retention")


def discard(path: str | Path, directory: Path) -> bool:
    """Delete one file, but only if it lives inside `directory`. Returns True if it was removed."""
    try:
        target, root = Path(path).resolve(), directory.resolve()
        if not target.is_relative_to(root) or not target.is_file():
            return False
        target.unlink()
        return True
    except OSError as e:
        log.warning("could not remove %s: %s", path, e)
        return False


def sweep(directory: Path, max_age_hours: float, now: float | None = None) -> int:
    """Delete `*.json` files directly inside `directory` that are older than `max_age_hours`.

    Leaves subdirectories, other file types and symlinks alone. Returns how many files were removed.
    """
    cutoff = (time.time() if now is None else now) - max_age_hours * 3600
    removed = 0
    try:
        entries = list(directory.glob("*.json"))
    except OSError as e:
        log.warning("could not scan %s: %s", directory, e)
        return 0
    for p in entries:
        try:
            if p.is_symlink() or not p.is_file() or p.stat().st_mtime >= cutoff:
                continue
            p.unlink()
            removed += 1
        except OSError as e:
            log.warning("could not remove %s: %s", p, e)
    return removed
