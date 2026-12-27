"""Runs the README's own commands on a machine that has never seen the project (D10.10).

    python3 .github/first_start.py          # in a fresh clone; needs nothing but Python and bash

It takes the commands out of the first code block under "Run it", so the README and this test cannot
drift apart, and stops at the first one that fails. `make dashboard` is a server and never ends by
itself: it has to answer within two minutes, and then it gets a Ctrl+C.

Exit codes: 0 all good, 1 a command failed, 2 there are no commands in the README.
"""

from __future__ import annotations

import contextlib
import http.client
import os
import re
import shutil
import signal
import subprocess
import sys
import time
import urllib.request
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HEADING = "Run it"
SERVER = "dashboard"                        # the make target that is a server
HEALTH = "http://127.0.0.1:8501/_stcore/health"
ANSWER_S = 120                              # so long may the server need for its first answer
STOP_S = 30                                 # and so long to end after Ctrl+C
LIMIT_S = 40 * 60                           # for all commands; the workflow's job ends after 45 min


@dataclass(frozen=True)
class Done:
    """One command that ran. `wrong` is empty if it was good."""

    command: str
    exit_code: int | None                   # None: we had to kill it
    seconds: float
    wrong: str = ""
    note: str = ""


def commands(readme: str) -> list[str]:
    """The lines of the first code block under "Run it", without their comments."""
    section = re.search(rf"^## {HEADING}\n(.*?)(?=^## |\Z)", readme, re.M | re.S)
    block = section and re.search(r"^```\w*\n(.*?)^```", section[1], re.M | re.S)
    lines = block[1].splitlines() if block else []
    return [c for c in (re.split(r"(?:^|\s)#", line)[0].strip() for line in lines) if c]


def start(command: str) -> subprocess.Popen[bytes]:
    """In a process group of its own, so that a signal reaches everything it started, as in a
    terminal. Its output goes straight to ours."""
    return subprocess.Popen(["bash", "-c", command], cwd=ROOT, start_new_session=True)


def kill(process: subprocess.Popen[bytes]) -> None:
    with contextlib.suppress(ProcessLookupError):
        os.killpg(process.pid, signal.SIGKILL)
    process.wait()


def run(command: str, limit_s: float) -> Done:
    began = time.monotonic()
    process = start(command)
    try:
        code: int | None = process.wait(max(limit_s, 0))
        wrong = f"exit code {code}" if code else ""
    except subprocess.TimeoutExpired:
        kill(process)
        code, wrong = None, "killed: the time for all commands was over"
    return Done(command, code, time.monotonic() - began, wrong)


def answers() -> bool:
    try:
        with urllib.request.urlopen(HEALTH, timeout=5) as answer:
            return bool(answer.status == 200)
    except (OSError, http.client.HTTPException):
        return False


def serve(command: str, limit_s: float) -> Done:
    """The time is the time until it answered. Its exit code after Ctrl+C is only written down:
    make calls every interrupted command failed."""
    if answers():                           # it would answer for ours
        return Done(command, None, 0, f"not started: something else answers on {HEALTH}")
    began = time.monotonic()
    process = start(command)
    try:
        while not answers():
            waited = time.monotonic() - began
            if process.poll() is not None:
                return Done(command, process.returncode, waited, "ended before it answered")
            if waited > min(ANSWER_S, limit_s):
                return Done(command, None, waited, f"no answer after {waited:.0f} s")
            time.sleep(0.5)
        waited = time.monotonic() - began
        os.killpg(process.pid, signal.SIGINT)
        try:
            code = process.wait(STOP_S)
        except subprocess.TimeoutExpired:
            return Done(command, None, waited, f"still there {STOP_S} s after Ctrl+C")
        return Done(command, code, waited, note="until it answered; then Ctrl+C")
    finally:
        kill(process)


def run_all(todo: list[str]) -> list[Done]:
    """One after the other, up to the first that fails."""
    end, done = time.monotonic() + LIMIT_S, []
    for command in todo:
        print(f"\n== {command}", flush=True)
        do = serve if SERVER in command.split() else run
        done.append(do(command, end - time.monotonic()))
        print(f"== {done[-1].wrong or 'good'}, {done[-1].seconds:.0f} s", flush=True)
        if done[-1].wrong:
            break
    return done


def summary(todo: list[str], done: list[Done], disk_bytes: int) -> str:
    good = len(done) == len(todo) and not done[-1].wrong
    lines = [f"### The README's commands on a new machine: {'all good' if good else 'FAILED'}", "",
             "| Command | Exit code | Time | |", "|---|---|---|---|"]
    lines += [f"| `{d.command}` | {'killed' if d.exit_code is None else d.exit_code} "
              f"| {d.seconds:.0f} s | {d.wrong or d.note} |" for d in done]
    lines += [f"| `{command}` | | | not run |" for command in todo[len(done):]]
    lines += ["", f"All together {sum(d.seconds for d in done):.0f} s, "
              f"{disk_bytes / 1e9:.1f} GB of disk used, user id {os.getuid()}."]
    return "\n".join(lines) + "\n"


def main() -> int:
    todo = commands((ROOT / "README.md").read_text(encoding="utf-8"))
    if not todo:
        print(f'README.md has no commands in a code block under "{HEADING}"', file=sys.stderr)
        return 2
    before = shutil.disk_usage("/").used
    done = run_all(todo)
    text = summary(todo, done, shutil.disk_usage("/").used - before)
    print(f"\n{text}", flush=True)
    if page := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(page, "a", encoding="utf-8") as out:
            out.write(text)
    return 1 if done[-1].wrong else 0


if __name__ == "__main__":
    raise SystemExit(main())
