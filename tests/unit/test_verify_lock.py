"""The DAG's steps and `make verify` never run side by side (Phase 7, D7.4). The real make target,
with a stand-in for verify's Spark container. No Airflow and no Docker are needed."""

from __future__ import annotations

import contextlib
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from tests.unit.test_airflow_commands import ROOT, commands

# Takes the place of `docker compose`: notes when verify's container would start and end.
STAND_IN = """import pathlib, sys, time
if "run" in sys.argv:
    here = pathlib.Path(__file__).parent
    (here / "verify_started").touch()
    while not (here / "verify_may_end").exists():
        time.sleep(0.05)
    (here / "verify_ended").touch()
    sys.exit(int((here / "verify_exit").read_text()))
"""


class Verify:
    """`make verify` in a folder of its own, with a lock of its own."""

    def __init__(self, folder: Path) -> None:
        self.folder, self.lock = folder, folder / "lock" / "heavy.lock"
        self.verdict = folder / "state" / "verify.json"     # never the owner's own (D8.1)
        self.started: list[subprocess.Popen[str]] = []
        (folder / "compose.py").write_text(STAND_IN)
        (folder / "verify_exit").write_text("0")

    def start(self) -> subprocess.Popen[str]:
        env = {k: v for k, v in os.environ.items()
               if k not in ("MAKEFLAGS", "MFLAGS", "MAKELEVEL")}
        self.started.append(subprocess.Popen(
            ["make", "--no-print-directory", "-o", "dirs", "-o", "spark-image", "verify",
             "MANIFEST=manifests/run_x.json", f"COMPOSE={sys.executable} {self.folder}/compose.py"],
            cwd=ROOT, env={**env, "VALKYRIE_HEAVY_LOCK": str(self.lock),
                           "VALKYRIE_STATE": str(self.verdict.parent)}, text=True,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True))
        return self.started[-1]

    def end_all(self) -> None:
        """Also after a test that failed: the stand-in would wait for ever."""
        for p in self.started:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(p.pid, signal.SIGKILL)

    def running(self) -> subprocess.Popen[str]:
        p = self.start()
        until(lambda: (self.folder / "verify_started").exists())
        return p

    def may_end(self) -> None:
        (self.folder / "verify_may_end").touch()

    def step(self, code: str, wait_s: float, log: list[str] | None = None) -> list[str]:
        """What the DAG's run() does."""
        with commands.never_next_to_verify((log if log is not None else []).append, self.lock,
                                           wait_s):
            return list(commands.run_command([sys.executable, "-c", code], 20))


@pytest.fixture
def verify(tmp_path: Path) -> Iterator[Verify]:
    v = Verify(tmp_path)
    yield v
    v.end_all()


def until(ready: Callable[[], Any], limit_s: float = 15) -> None:
    end = time.monotonic() + limit_s
    while not ready():
        assert time.monotonic() < end
        time.sleep(0.05)


def test_verify_is_refused_while_a_step_runs(verify: Verify) -> None:
    with commands.never_next_to_verify(path=verify.lock):
        out, err = (p := verify.start()).communicate(timeout=20)
        assert p.returncode == 2 and "refused: a step of the DAG gold_warehouse" in err
        assert not (verify.folder / "verify_started").exists()
    verify.may_end()                                   # the step is done, so now it may
    assert verify.start().wait(20) == 0
    assert (verify.folder / "verify_ended").exists()


def test_only_a_verdict_is_written_down_for_the_dashboard(verify: Verify) -> None:
    """0 is "passed", 1 is "failed". A refusal or a crash says nothing about the lake."""
    verify.may_end()
    for code, noted in ((0, 0), (1, 1), (2, 1), (137, 1)):
        (verify.folder / "verify_exit").write_text(str(code))
        assert (verify.start().wait(20) == 0) == (code == 0)
        verdict = json.loads(verify.verdict.read_text())
        assert verdict["exit"] == noted and time.time() - verdict["at"] < 20
    verify.verdict.unlink()
    with commands.never_next_to_verify(path=verify.lock):
        assert verify.start().wait(20) == 2
    assert not verify.verdict.exists()


def test_a_step_waits_until_verify_has_ended(verify: Verify) -> None:
    p, log = verify.running(), []                      # type: ignore[var-annotated]
    ended = verify.folder / "verify_ended"
    late = subprocess.Popen(["sh", "-c", f"sleep 1.5; touch {verify.folder}/verify_may_end"])
    t0 = time.monotonic()
    assert verify.step(f"import os; print(os.path.exists({str(ended)!r}))", 20, log) == ["True"]
    assert time.monotonic() - t0 > 1 and log == ["waits until make verify has ended, at most 20 s"]
    assert (p.wait(10), late.wait(10)) == (0, 0)


def test_a_step_that_waited_too_long_failed_and_was_not_refused(verify: Verify) -> None:
    """A refusal would never be tried again, and verify does end."""
    p = verify.running()
    with pytest.raises(commands.Failed, match="make verify still runs after 1 s"):
        verify.step("raise SystemExit('never started')", 1)
    verify.may_end()
    assert p.wait(10) == 0


def test_two_steps_do_not_wait_for_each_other(verify: Verify) -> None:
    with commands.never_next_to_verify(path=verify.lock):
        assert verify.step("print('both')", 1) == ["both"]


def test_a_killed_verify_leaves_no_lock(verify: Verify) -> None:
    p = verify.running()
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()
    assert verify.step("print('goes on')", 5) == ["goes on"]


def test_make_and_the_dag_use_the_same_file(monkeypatch: pytest.MonkeyPatch) -> None:
    env = {k: v for k, v in os.environ.items() if k not in ("MAKEFLAGS", "VALKYRIE_HEAVY_LOCK")}
    out = subprocess.run(["make", "-n", "verify", "MANIFEST=x"], cwd=ROOT, env=env, text=True,
                         capture_output=True, check=True).stdout
    where = subprocess.run([sys.executable, "-c", "import commands; print(commands.HEAVY_LOCK)"],
                           cwd=ROOT / "airflow/dags", env=env, text=True, capture_output=True,
                           check=True).stdout.strip()
    # The question before, and the lock that verify's container holds until it has ended.
    assert f"flock --nonblock {where} true" in out
    assert f"--conflict-exit-code 2 {where} docker compose --profile tools run" in out
