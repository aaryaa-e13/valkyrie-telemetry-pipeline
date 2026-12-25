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
  stays; the fix is to re-run the same replay id: the wrapper then takes the stale lease
  over (`take_over_stale`, D3.10) if its owner is dead on this host and no container of
  the job's service runs. `force_release` is the operator's `make replay-unlock
  CONFIRM=1` (WARNING-logged; never run without the owner's OK), now only a fallback.

The same file format and the same takeover rule serve `gold.lease` (e2e/gold_run.py).

The file holds one JSON object: {"holder", "started_at", "host", "pid", "boot_id",
"pid_started"}. A file that is not valid JSON still counts as held: its presence is what
matters.

A process number alone does not say who the owner is: after a restart of the laptop the
numbers start again from the bottom, and a stranger can have the old one. So the lease also
says in which boot its owner ran and when that process started (`owner_alive`, D7.4c). A
lease from before that has only the number, and is judged by the number.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import socket
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

log = logging.getLogger("streaming.lease")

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
    boot_id: str | None = None                    # None: an older lease, or not readable here
    pid_started: int | None = None                # clock ticks from the boot to the start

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
        boot, started = d.get("boot_id"), d.get("pid_started")
        return Lease(str(d["holder"]), str(d["started_at"]), str(d["host"]), int(d["pid"]),
                     None if boot is None else str(boot),
                     None if started is None else int(started))
    except (ValueError, KeyError, TypeError):
        return Lease(f"<unreadable lease: {text[:80]!r}>", "?", "?", -1)


def acquire(path: str | Path, holder: str, now: datetime | None = None) -> Lease:
    """Create the lease for `holder`; LeaseHeldError if any lease exists."""
    if not holder or not holder.strip():
        raise ValueError("a lease needs a non-blank holder")
    p = Path(path)
    lease = Lease(holder, (now or datetime.now(UTC)).isoformat(timespec="milliseconds"),
                  socket.gethostname(), os.getpid(), boot_id(), process_start(os.getpid()))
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


def pid_alive(pid: int) -> bool:
    """True if a process with this pid runs on this host (or the pid is unknown). One that has
    ended, and that its parent has not cleared away yet (a zombie), is gone: it only keeps its
    number (D5.1)."""
    if pid <= 0:
        return True                     # unknown: never treated as dead
    with contextlib.suppress(PermissionError):         # exists, owned by someone else
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
    return process_state(pid) not in ("Z", "X")


def boot_id() -> str | None:
    """Linux makes a new one at every start of the machine. None if it cannot be read."""
    try:
        return Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip() or None
    except OSError:
        return None


def _stat(pid: int) -> list[str]:
    """The fields of the process's `stat` from the third on. [] if it cannot be read. The name in
    field 2 may hold blanks and brackets, so count after it."""
    try:
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
        return stat.rsplit(")", 1)[1].split()
    except (OSError, IndexError):
        return []


def process_state(pid: int) -> str | None:
    """Field 3: R runs, S sleeps, Z has ended and is not cleared away ... None: not readable."""
    return next(iter(_stat(pid)), None)


def process_start(pid: int) -> int | None:
    """When this process started, in clock ticks since the boot (field 22). None if that cannot be
    read."""
    try:
        return int(_stat(pid)[19])
    except (IndexError, ValueError):
        return None


def owner_alive(held: Lease) -> bool:
    """True if the process that took this lease still exists on this host: its number, the boot and
    its start all fit. What the lease does not say, or what cannot be read here, proves nothing:
    then the rest decides, for an older lease the number alone."""
    if held.pid <= 0 or not pid_alive(held.pid):
        return held.pid <= 0            # unknown: never treated as dead
    for then, now in ((held.boot_id, boot_id()), (held.pid_started, process_start(held.pid))):
        if then is not None and now is not None and then != now:
            return False                # the number belongs to a stranger now
    return True


@dataclass(frozen=True)
class Takeover:
    """What take_over_stale did: the stale lease, where it was kept, the new lease."""

    stale: Lease
    kept_as: str
    new: Lease


def take_over_stale(path: str | Path, holder: str, *, service_running: Callable[[], bool],
                    expect_holder: str | None = None,
                    now: datetime | None = None) -> Takeover:
    """Replace a STALE lease with one for `holder` (D3.10). Raises LeaseError (the lease
    is not provably stale, or another taker won) and changes nothing in that case.

    Stale means all of: the lease is readable; it was written on this host; its owner is
    not alive (`owner_alive`); `service_running()` is False (no container of the job's
    service runs); and, when given, its holder is `expect_holder` (replay: the same replay id).

    Atomic: the stale file is renamed aside (`<name>.stale-<UTC>-<pid>`, kept as
    evidence, never deleted), then the new lease is created with O_EXCL. If the file
    renamed aside is not the lease that was judged (it was replaced in between), it is
    put back with a hard link (only if no new lease exists) and the call refuses.
    """
    p = Path(path)
    held = read(p)
    if held is None:
        raise LeaseError(f"no lease at {p} to take over")
    why = None
    if expect_holder is not None and held.holder != expect_holder:
        why = f"it is held by {held.holder}, not {expect_holder}"
    elif held.host != socket.gethostname():
        why = f"it was written on host {held.host!r}, not here ({socket.gethostname()!r})"
    elif owner_alive(held):
        why = f"its pid {held.pid} is alive (or unknown)"
    elif service_running():
        why = "a container of the job's service is running"
    if why is not None:
        raise LeaseHeldError(f"lease {p} ({held.describe()}) is not stale: {why}")
    stamp = (now or datetime.now(UTC)).strftime("%Y%m%dT%H%M%S%fZ")
    aside = p.with_name(f"{p.name}.stale-{stamp}-{held.pid}")
    try:
        os.rename(p, aside)
    except FileNotFoundError:
        raise LeaseHeldError(f"lease {p} vanished during the takeover") from None
    if read(aside) != held:                         # replaced between our read and rename
        with contextlib.suppress(FileExistsError):       # a new lease exists: keep it
            os.link(aside, p)
        raise LeaseHeldError(f"lease {p} changed during the takeover; not taken over")
    new = acquire(p, holder, now)                   # O_EXCL: another taker would win here
    log.warning("stale lease taken over", extra={"fields": {
        "lease": str(p), "stale": asdict(held), "kept_as": str(aside), "new": asdict(new)}})
    return Takeover(held, str(aside), new)
