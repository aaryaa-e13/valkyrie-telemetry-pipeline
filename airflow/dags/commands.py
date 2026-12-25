"""Runs one of our commands for an Airflow task (Phase 7, D7.2). Knows nothing of Airflow.

The commands are the Python modules behind our make targets, not make itself: make ends with 2 for
every failed command, and then "failed" and "refused" look the same.

    0   done                                                -> the output's lines
    2   refused: trying again cannot help                   -> Refused
    1   failed, or somebody else is at work ("busy")        -> Failed
    another code, a signal, too slow: may heal              -> Failed

The command dies with its task: `setpriv --pdeathsig KILL`. And the task dies with the process of
Airflow that watches it: `die_with_parent`. Otherwise a kill would leave a running command behind,
and the next try would meet it (D7.3). If the task is not killed but ended, by its time limit or by
Airflow, everything that the command started ends too (`end_group`, D7.2c)."""

from __future__ import annotations

import contextlib
import ctypes
import fcntl
import json
import os
import queue
import signal
import subprocess
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[2]
EXIT_REFUSED = 2
GRACE_S = 30                              # between SIGTERM and SIGKILL
LAST_LINES_S = 2                          # a child may keep the output open after the command's end
LIMIT = "the limit"
# The DAG's steps share this lock, `make verify` wants it alone (D7.4). One file for the laptop, not
# one per checkout: they all use the same memory. The Makefile has the same path (a test compares).
HEAVY_LOCK = Path(os.environ.get("VALKYRIE_HEAVY_LOCK")
                  or Path.home() / ".local" / "state" / "valkyrie" / "heavy.lock")
WAIT_FOR_VERIFY_S = 15 * 60               # verify takes about 5 min on the live lake
PR_SET_PDEATHSIG = 1                      # from <linux/prctl.h>; what setpriv uses too


class Refused(Exception):
    """The command refused (exit 2). Never try again: the answer would be the same."""


class Failed(Exception):
    """The command failed, or somebody else was at work. Trying again can help. `line`: the last
    line it printed, usually the step's own."""

    def __init__(self, why: str, line: str = "") -> None:
        super().__init__(why)
        self.line = line

    def found_differences(self) -> bool:
        """`COMPARE {"differences": 1, ...}`: here trying again cannot help."""
        try:
            return bool(json.loads(self.line.partition(" ")[2])["differences"])
        except (ValueError, KeyError, TypeError):
            return False


def python(repo: Path = REPO) -> str:
    """The repo's own Python, not Airflow's: the two need different packages."""
    return str(repo / ".venv" / "bin" / "python")


def gold_command() -> list[str]:
    """Gold is always made on the live lake. If the other steps read another one (tests), a gold
    run would not belong to them, and nobody asked for it."""
    if lake := os.environ.get("VALKYRIE_LAKE"):
        raise Refused(f"VALKYRIE_LAKE is {lake}, but gold can only be made on the live lake")
    return [python(), "-m", "e2e.gold_run"]


def warehouse_command(step: str, load_id: int | None = None, lake: str | None = None
                      ) -> list[str]:
    """As `make warehouse-<step> LOAD_ID=<load_id>` (a unit test compares the two)."""
    return [python(), "-m", "warehouse.pipeline", step,
            *(["--load-id", str(load_id)] if load_id is not None else []),
            "--lake", lake or os.environ.get("VALKYRIE_LAKE") or "data/lake"]


def clean_environment() -> dict[str, str]:
    """Airflow's own settings hold its database password; our commands need none of them."""
    return {k: v for k, v in os.environ.items()
            if not k.startswith(("AIRFLOW", "_AIRFLOW", "VALKYRIE_AIRFLOW", "PYTHON",
                                "VIRTUAL_ENV"))}


def die_with_parent() -> None:
    """From now on this process gets SIGKILL when the one that started it ends. Airflow does not do
    that: if it loses the process that watches a task, it calls the try failed and starts the next
    one, and the first one works on. If the parent is gone already, the next print fails, because
    it goes to the parent: that is why run_command prints before it starts anything."""
    if ctypes.CDLL(None, use_errno=True).prctl(PR_SET_PDEATHSIG, signal.SIGKILL, 0, 0, 0) != 0:
        raise Failed(f"prctl: {os.strerror(ctypes.get_errno())}")


def say_now(line: str) -> None:
    print(line, flush=True)


@contextlib.contextmanager
def never_next_to_verify(say: Callable[[str], None] = say_now, path: Path = HEAVY_LOCK,
                         wait_s: float = WAIT_FOR_VERIFY_S) -> Iterator[None]:
    """Waits while `make verify` runs, and keeps it out until this step has ended: together they
    need more memory than the laptop gives. It waits here instead of ending "busy", because verify
    takes longer than all tries together. The kernel frees the lock when its holder dies, however
    that happens."""
    path.parent.mkdir(parents=True, exist_ok=True)
    end, told = time.monotonic() + wait_s, False
    with path.open("a") as lock:
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() > end:
                    raise Failed(f"make verify still runs after {wait_s:.0f} s") from None
            if not told:
                say(f"waits until make verify has ended, at most {wait_s:.0f} s")
                told = True
            time.sleep(0.5)
        yield


def run_command(command: Sequence[str], timeout_s: float, say: Callable[[str], None] = say_now,
                cwd: Path = REPO, grace_s: float = GRACE_S) -> list[str]:
    """Runs it, copies each line of its output to the task's log, and translates its exit code.

    The command and everything it starts are one process group. At the limit, or if Airflow ends
    the task early, SIGTERM goes to all of them, and SIGKILL to what is left after `grace_s`
    (`end_group`)."""
    say(f"$ {' '.join(command)}")
    lines: list[str] = []
    output: queue.SimpleQueue[str | None] = queue.SimpleQueue()

    def take(line: str) -> None:
        lines.append(line.rstrip("\n"))
        say(lines[-1])

    with sigterm_noted() as told:
        # stdin: a task's own is its channel to Airflow, and not for the command (D7.5).
        p = subprocess.Popen(["setpriv", "--pdeathsig", "KILL", *command], cwd=cwd, text=True,
                             stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT,
                             env=clean_environment(), process_group=0)
        threading.Thread(target=read_lines, args=(p.stdout, output), daemon=True).start()
        try:
            why = follow(p, output, take, time.monotonic() + timeout_s, told)
        finally:                               # also if Airflow's own limit ends the task here
            end_group(p, grace_s)
    with contextlib.suppress(queue.Empty):     # what it said while it ended
        while (line := output.get(timeout=0.5)) is not None:
            take(line)
    last = next((x for x in reversed(lines) if x.strip()), "no output")
    if why == LIMIT:
        raise Failed(f"stopped after {timeout_s:.0f} s: {last}")
    if why:
        raise Failed(f"{why}: {last}")
    if p.returncode == EXIT_REFUSED:
        raise Refused(last)
    if p.returncode != 0:
        raise Failed(f"exit {p.returncode}: {last}", last)
    return lines


@contextlib.contextmanager
def sigterm_noted() -> Iterator[threading.Event]:
    """Airflow ends a task with SIGTERM to the task's own process group. The command is not in it,
    so the task has to pass it on. Airflow's own answer to the signal would do nothing here."""
    told = threading.Event()
    before = signal.signal(signal.SIGTERM, lambda *_: told.set())
    try:
        yield told
    finally:
        signal.signal(signal.SIGTERM, before or signal.SIG_DFL)


def read_lines(pipe: Iterable[str], output: queue.SimpleQueue[str | None]) -> None:
    """In a thread of its own: a child that keeps the output open must not hold up the limit."""
    for line in pipe:
        output.put(line)
    output.put(None)


def follow(p: subprocess.Popen[str], output: queue.SimpleQueue[str | None],
           take: Callable[[str], None], end: float, told: threading.Event) -> str | None:
    """Copies the output until the command has ended (None), or says why it must be stopped."""
    more, ended = True, 0.0
    while True:
        now = time.monotonic()
        if p.poll() is not None:
            ended = ended or now
            if not more or now - ended > LAST_LINES_S:
                return None
        if told.is_set():
            return "Airflow ended the task early"
        if now >= end:
            return LIMIT
        if not more:
            time.sleep(0.05)
            continue
        with contextlib.suppress(queue.Empty):
            line = output.get(timeout=0.1)
            more = line is not None
            if line is not None:
                take(line)


def end_group(p: subprocess.Popen[str], grace_s: float) -> None:
    """Returns when no process of the group is left. After a normal end that is at once.

    SIGTERM goes from the bottom up: to a process only when none of its children runs any more. If
    all get it at once, `docker` cuts off its own child `docker compose run` before that one can
    tell the container, and the container works on (seen with Docker 29.9 and Compose 5.7)."""
    end, told = time.monotonic() + grace_s, set[int]()
    while group := running_group(p.pid):
        if time.monotonic() < end:
            which, whom = signal.SIGTERM, set(group) - set(group.values()) - told
        elif time.monotonic() < end + 5:
            which, whom = signal.SIGKILL, set(group)
        else:
            break
        for pid in whom:
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, which)
        told |= whom
        time.sleep(0.05)
        p.poll()                               # otherwise its entry stays for ever
    p.poll()


def running_group(group: int) -> dict[int, int]:
    """Every process of this process group that has not ended -> its parent."""
    found = {}
    for folder in Path("/proc").iterdir():
        if folder.name.isdigit():
            with contextlib.suppress(OSError):
                state, parent, its_group = (folder / "stat").read_text().rsplit(")", 1)[1].split(
                    )[:3]
                if int(its_group) == group and state not in "ZX":
                    found[int(folder.name)] = int(parent)
    return found


def said(lines: Sequence[str], step: str) -> dict[str, Any]:
    """What the step's own line says: `LOAD {"load_id": 7, ...}`."""
    mark = f"{step.upper()} "
    found = [x[len(mark):] for x in lines if x.startswith(mark + "{")]
    if not found:
        raise Failed(f"the command ended well, but printed no {mark}line")
    return dict(json.loads(found[-1]))
