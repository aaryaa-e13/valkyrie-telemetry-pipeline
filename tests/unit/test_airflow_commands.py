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
    while Path(f"/proc/{pid}").exists() and time.monotonic() < end:
        time.sleep(0.05)
    assert not Path(f"/proc/{pid}").exists()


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
