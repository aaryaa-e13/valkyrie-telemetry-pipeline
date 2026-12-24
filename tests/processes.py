"""Has a process ended? For tests that kill something and look afterwards."""

from __future__ import annotations

from pathlib import Path


def gone(pid: int) -> bool:
    """True once it has ended. Its folder in /proc proves nothing: an ended process stays there as a
    zombie ("Z") until its parent asks how it ended, and on some machines nobody ever does."""
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] in "ZX"
    except (FileNotFoundError, ProcessLookupError):
        return True
