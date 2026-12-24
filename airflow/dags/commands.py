"""Runs one of our commands for an Airflow task (Phase 7, D7.2). Knows nothing of Airflow.

The commands are the Python modules behind our make targets, not make itself: make ends with 2 for
every failed command, and then "failed" and "refused" look the same.

    0   done                                                -> the output's lines
    2   refused: trying again cannot help                   -> Refused
    1   failed, or somebody else is at work ("busy")        -> Failed
    another code, a signal, too slow: may heal              -> Failed

The command dies with its task: `setpriv --pdeathsig KILL`. Otherwise a killed task would leave a
running command behind, and the next try would meet it."""

from __future__ import annotations

import json
import os
import subprocess
import threading
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[2]
EXIT_REFUSED = 2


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


def run_command(command: Sequence[str], timeout_s: float, say: Callable[[str], None] = print,
                cwd: Path = REPO) -> list[str]:
    """Runs it, copies each line of its output to the task's log, and translates its exit code."""
    say(f"$ {' '.join(command)}")
    lines: list[str] = []
    p = subprocess.Popen(["setpriv", "--pdeathsig", "KILL", *command], cwd=cwd, text=True,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=clean_environment())
    late = threading.Event()

    def stop() -> None:
        late.set()
        p.kill()

    clock = threading.Timer(timeout_s, stop)
    clock.start()
    try:
        assert p.stdout
        for line in p.stdout:
            lines.append(line.rstrip("\n"))
            say(lines[-1])
        code = p.wait()
    finally:                                   # also if Airflow ends the task in the middle
        clock.cancel()
        p.kill()
        p.wait()
    last = next((x for x in reversed(lines) if x.strip()), "no output")
    if late.is_set():
        raise Failed(f"stopped after {timeout_s:.0f} s: {last}")
    if code == EXIT_REFUSED:
        raise Refused(last)
    if code != 0:
        raise Failed(f"exit {code}: {last}", last)
    return lines


def said(lines: Sequence[str], step: str) -> dict[str, Any]:
    """What the step's own line says: `LOAD {"load_id": 7, ...}`."""
    mark = f"{step.upper()} "
    found = [x[len(mark):] for x in lines if x.startswith(mark + "{")]
    if not found:
        raise Failed(f"the command ended well, but printed no {mark}line")
    return dict(json.loads(found[-1]))
