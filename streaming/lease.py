"""The writer lease: one file that keeps the streaming job and a replay apart (D3.8).

Phase 3 plan section 4, slice 3 plan section 3.4. Standard library only, so the laptop
wrapper (`e2e/replay_run.py`), the streaming job's start-up and the replay job can all
use it without Spark.

    data/lake/_control/writer.lease      (default: next to the silver control table)

* Only the laptop wrapper creates it (`acquire`, `O_CREAT | O_EXCL`: if the file exists
  the call fails, so two wrappers cannot both hold it). The containers only read it.
* While it exists, the streaming job refuses to start (`refuse_if_held`, exit 2).
* The replay job checks that it is held by its own replay id (`check_held_by`).
* The wrapper removes it only after a completed replay (`release`). After a crash it
  stays; the fix is to re-run the same replay id. `force_release` is the operator's
  `make replay-unlock CONFIRM=1` (WARNING-logged; never run without the owner's OK).

The file holds one JSON object: {"holder", "started_at", "host", "pid"}. A file that is
not valid JSON still counts as held: its presence is what matters.
"""

from __future__ import annotations

import json
import os
import socket
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

LEASE_NAME = "writer.lease"


class LeaseError(Exception):
    """The lease is not in the state the caller needs."""


class LeaseHeldError(LeaseError):
    """The lease exists (someone else may be writing)."""


@dataclass(frozen=True)
class Lease:
    holder: str
    started_at: str
    host: str
    pid: int

    def describe(self) -> str:
        return f"{self.holder} (since {self.started_at}, host {self.host}, pid {self.pid})"


def default_path(control_path: str | Path) -> Path:
    """`<parent of the silver control table>/writer.lease`."""
    return Path(control_path).parent / LEASE_NAME


def read(path: str | Path) -> Lease | None:
    """The lease, or None if there is none. An unreadable file is still a lease."""
    p = Path(path)
    try:
        text = p.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    try:
        d = json.loads(text)
        return Lease(str(d["holder"]), str(d["started_at"]), str(d["host"]), int(d["pid"]))
    except (ValueError, KeyError, TypeError):
        return Lease(f"<unreadable lease: {text[:80]!r}>", "?", "?", -1)


def acquire(path: str | Path, holder: str, now: datetime | None = None) -> Lease:
    """Create the lease for `holder`; LeaseHeldError if any lease exists."""
    if not holder or not holder.strip():
        raise ValueError("a lease needs a non-blank holder")
    p = Path(path)
    lease = Lease(holder, (now or datetime.now(UTC)).isoformat(timespec="milliseconds"),
                  socket.gethostname(), os.getpid())
    try:
        fd = os.open(p, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
    except FileExistsError:
        held = read(p)
        raise LeaseHeldError(f"writer lease {p} is held by "
                             f"{held.describe() if held else '<vanished>'}") from None
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(json.dumps(asdict(lease), sort_keys=True))
        f.flush()
        os.fsync(f.fileno())
    return lease


def refuse_if_held(path: str | Path) -> None:
    """The streaming job's start-up check: LeaseHeldError if the lease exists."""
    held = read(path)
    if held is not None:
        raise LeaseHeldError(f"writer lease held by {held.holder}: {path} "
                             f"({held.describe()}). A replay (or another writer) is "
                             "running or crashed; re-run the same replay id to finish it")


def check_held_by(path: str | Path, holder: str) -> Lease:
    """The replay job's check: the lease exists and names `holder`."""
    held = read(path)
    if held is None:
        raise LeaseError(f"writer lease {path} is not held; run the replay through "
                         "`make replay` (the wrapper takes the lease)")
    if held.holder != holder:
        raise LeaseHeldError(f"writer lease {path} is held by {held.describe()}, "
                             f"not by {holder}")
    return held


def release(path: str | Path, holder: str) -> None:
    """Remove the lease, only if `holder` holds it."""
    check_held_by(path, holder)
    Path(path).unlink()


def force_release(path: str | Path) -> Lease | None:
    """Remove whatever lease exists (operator action); returns what was removed."""
    held = read(path)
    if held is not None:
        Path(path).unlink()
    return held
