"""What an Airflow task does with a command's exit code (Phase 7, D7.2). No Airflow is needed."""

from __future__ import annotations

import importlib.util
import os
import re
import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path
from types import ModuleType

import pytest

from tests.processes import gone

ROOT = Path(__file__).resolve().parents[2]


def _module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("commands", ROOT / "airflow/dags/commands.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


commands = _module()


def py(code: str) -> list[str]:
    return [sys.executable, "-c", textwrap.dedent(code)]


def test_exit_0_gives_the_output_and_copies_it_to_the_log() -> None:
    log: list[str] = []
    out = commands.run_command(py("import sys; print('one'); print('two', file=sys.stderr)"), 20,
                               log.append)
    assert sorted(out) == ["one", "two"] and log[1:] == out and log[0].startswith("$ ")


@pytest.mark.parametrize("code, error", [(2, "Refused"), (1, "Failed"), (3, "Failed"),
                                         (99, "Failed"), (137, "Failed")])
def test_only_exit_2_is_a_refusal(code: int, error: str) -> None:
    with pytest.raises(getattr(commands, error), match="why it ended"):
        commands.run_command(py(f"print('why it ended'); raise SystemExit({code})"), 20)


def test_a_signal_and_a_time_limit_are_failures() -> None:
    with pytest.raises(commands.Failed, match="exit -9"):
        commands.run_command(py("import os; os.kill(os.getpid(), 9)"), 20)
    t0 = time.monotonic()
    with pytest.raises(commands.Failed, match="stopped after 1 s"):
        commands.run_command(py("import time; time.sleep(60)"), 1)
    assert time.monotonic() - t0 < 10


def test_the_command_does_not_get_airflows_channel() -> None:
    """Airflow talks with a task over the task's standard input. A command that shared it could
    read Airflow's answers away, and would hold it open when the task is dead (D7.5)."""
    reads = "import sys; print('it read', repr(sys.stdin.read()))"
    task = subprocess.run(py(f"""
        import sys
        sys.path.insert(0, {str(ROOT / 'airflow/dags')!r})
        from commands import run_command
        run_command([sys.executable, "-c", {reads!r}], 20)
        """), input="Airflow's answer", capture_output=True, text=True, check=True, timeout=30)
    assert task.stdout.splitlines()[-1].endswith("it read ''")


def test_the_command_dies_with_its_task(tmp_path: Path) -> None:
    """SIGKILL gives the task no moment to clean up."""
    pid_file = tmp_path / "pid"
    child = f"import os, time; open({str(pid_file)!r}, 'w').write(str(os.getpid())); time.sleep(60)"
    task = subprocess.Popen(py(f"""
        import sys
        sys.path.insert(0, {str(ROOT / 'airflow/dags')!r})
        from commands import run_command
        run_command([sys.executable, "-c", {child!r}], 60)
        """))
    end = time.monotonic() + 15
    while not (pid_file.exists() and pid_file.read_text()):
        assert time.monotonic() < end
        time.sleep(0.05)
    pid = int(pid_file.read_text())
    os.kill(task.pid, signal.SIGKILL)
    task.wait()
    while not gone(pid) and time.monotonic() < end:
        time.sleep(0.05)
    assert gone(pid)


# --- the command and everything it starts (D7.2c) ----------------------------------------------
# A command with one child. The child notes its pid, and each SIGTERM that it gets. It sleeps far
# longer than SOON_S: on a busy laptop all this takes seconds, but whoever waits for the child is
# seen at once (M10).
SOON_S = 20
CHILD = """
import os, pathlib, signal, sys, time
notes = pathlib.Path(sys.argv[1])
def told(*_):
    notes.open("a").write("told ")
    if sys.argv[2] == "obeys":
        os._exit(0)
signal.signal(signal.SIGTERM, told)
notes.write_text(f"{os.getpid()} ")
time.sleep(60)
"""


def with_child(notes: Path, kind: str = "obeys", then: str = "time.sleep(60)",
               session: bool = False) -> list[str]:
    return py(f"""
        import pathlib, subprocess, sys, time
        subprocess.Popen([sys.executable, "-c", {CHILD!r}, {str(notes)!r}, {kind!r}],
                         start_new_session={session})
        while not (pathlib.Path({str(notes)!r}).exists()
                   and pathlib.Path({str(notes)!r}).read_text()):
            time.sleep(0.02)
        print("at work", flush=True)
        {then}
        """)


def child_of(notes: Path) -> tuple[int, int]:
    """The child's pid, and how often it got SIGTERM."""
    pid, *told = notes.read_text().split()
    return int(pid), len(told)


@pytest.mark.parametrize("kind, grace_s", [("obeys", 30), ("ignores it", 1)])
def test_at_the_limit_everything_that_the_command_started_ends(
        kind: str, grace_s: float, tmp_path: Path) -> None:
    """The child keeps the output open. Before, the limit of 2 s came only when the child had
    ended by itself (the mentor)."""
    log: list[str] = []
    t0 = time.monotonic()
    with pytest.raises(commands.Failed, match="stopped after 2 s: at work"):
        commands.run_command(with_child(tmp_path / "n", kind), 2, log.append, grace_s=grace_s)
    assert 2 <= time.monotonic() - t0 < SOON_S and log[-1] == "at work"
    pid, told = child_of(tmp_path / "n")
    assert told == 1 and gone(pid)


def test_a_child_outside_the_group_cannot_hold_up_the_limit(tmp_path: Path) -> None:
    t0 = time.monotonic()
    try:
        with pytest.raises(commands.Failed, match="stopped after 3 s"):
            commands.run_command(with_child(tmp_path / "n", session=True), 3)
        assert time.monotonic() - t0 < SOON_S
    finally:
        os.kill(child_of(tmp_path / "n")[0], signal.SIGKILL)


def test_a_command_that_ended_well_leaves_no_child(tmp_path: Path) -> None:
    t0 = time.monotonic()
    assert commands.run_command(with_child(tmp_path / "n", then="pass"), 60) == ["at work"]
    pid, told = child_of(tmp_path / "n")
    assert time.monotonic() - t0 < SOON_S and told == 1 and gone(pid)


def test_when_airflow_ends_the_task_the_whole_group_ends(tmp_path: Path) -> None:
    """Airflow sends SIGTERM to the task's own process group. The command has another one."""
    notes = tmp_path / "n"
    task = subprocess.Popen(py(f"""
        import sys
        sys.path.insert(0, {str(ROOT / 'airflow/dags')!r})
        from commands import Failed, run_command
        try:
            run_command({with_child(notes)!r}, 60)
        except Failed as why:
            print("FAILED", why)
        """), stdout=subprocess.PIPE, text=True, process_group=0)
    end = time.monotonic() + 15
    while not (notes.exists() and notes.read_text()):
        assert time.monotonic() < end
        time.sleep(0.02)
    os.killpg(task.pid, signal.SIGTERM)
    try:
        out, _ = task.communicate(timeout=10)
    finally:
        task.kill()
    pid, told = child_of(notes)
    assert "FAILED Airflow ended the task early" in out and told == 1
    assert gone(pid)


def test_airflows_own_answer_to_the_signal_comes_back() -> None:
    before = signal.getsignal(signal.SIGTERM)
    commands.run_command(py("pass"), 20)
    assert signal.getsignal(signal.SIGTERM) is before


def test_the_task_and_its_command_die_with_airflows_process(tmp_path: Path) -> None:
    """Three processes, as in Airflow: one that watches, the task, the command."""
    pids = tmp_path / "pids"
    note = f"import os; open({str(pids)!r}, 'a').write(str(os.getpid()) + chr(10))"
    task = textwrap.dedent(f"""
        import sys
        {note}
        sys.path.insert(0, {str(ROOT / 'airflow/dags')!r})
        from commands import die_with_parent, run_command
        die_with_parent()
        run_command([sys.executable, "-c", {note + "; import time; time.sleep(60)"!r}], 60)
        """)
    watches = subprocess.Popen(py(f"import subprocess, sys; "
                                  f"subprocess.run([sys.executable, '-c', {task!r}])"),
                               stdout=subprocess.DEVNULL)
    end = time.monotonic() + 15
    while not pids.exists() or len(pids.read_text().split()) < 2:
        assert time.monotonic() < end
        time.sleep(0.05)
    os.kill(watches.pid, signal.SIGKILL)
    watches.wait()
    end = time.monotonic() + 5
    while left := [p for p in pids.read_text().split() if not gone(int(p))]:
        assert time.monotonic() < end, left
        time.sleep(0.05)


def test_the_steps_own_line() -> None:
    lines = ["noise", 'LOAD {"load_id": 6}', "LOAD of work", 'LOAD {"load_id": 7}', ""]
    assert commands.said(lines, "load") == {"load_id": 7}
    with pytest.raises(commands.Failed, match="no BUILD line"):
        commands.said(lines, "build")


def test_airflows_settings_do_not_reach_our_commands(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "a password")
    monkeypatch.setenv("PYTHONPATH", "airflow's folders")
    out = commands.run_command(py("import os; print(sorted(k for k in os.environ if 'AIRFLOW' in k "
                                  "or 'PYTHONPATH' in k), 'PATH' in os.environ)"), 20)
    assert out == ["[] True"]


def _make(target: str, *variables: str) -> str:
    """The last command line that make would run for a target. Settings of an outer make (`make
    test-unit VENV=...`) would reach this one through MAKEFLAGS."""
    env = {k: v for k, v in os.environ.items() if k not in ("MAKEFLAGS", "MFLAGS", "MAKELEVEL")}
    out = subprocess.run(["make", "-n", "--no-print-directory", target, *variables], cwd=ROOT,
                         capture_output=True, text=True, check=True, env=env).stdout
    return re.sub(r"\s+", " ", out.strip().splitlines()[-1]).strip()


@pytest.mark.parametrize("target, command", [
    ("gold", commands.gold_command()),
    ("warehouse-load", commands.warehouse_command("load")),
    ("warehouse-build", commands.warehouse_command("build", 7)),
    ("warehouse-compare", commands.warehouse_command("compare", 7)),
    ("warehouse-release", commands.warehouse_command("release", 7))])
def test_the_same_commands_as_the_make_targets(target: str, command: list[str],
                                               monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("VALKYRIE_LAKE", raising=False)
    mine = " ".join(command).replace(str(ROOT / ".venv/bin/python"), ".venv/bin/python")
    assert _make(target, "LOAD_ID=7") in (mine, mine.replace(" --load-id 7", ""))
