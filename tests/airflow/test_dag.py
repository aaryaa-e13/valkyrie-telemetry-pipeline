"""The DAG file, without a scheduler and without a database: it loads, has the right five steps in
the right order, and the right tries (Phase 7, D7.2). Runs with .venv-airflow."""

from __future__ import annotations

import ast
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from airflow.sdk.exceptions import AirflowFailException

DAGS = Path(__file__).resolve().parents[2] / "airflow" / "dags"
sys.path.insert(0, str(DAGS))                      # as Airflow does with its folder of DAGs

import commands  # noqa: E402
import gold_warehouse as module  # noqa: E402

ORDER = ["gold", "load", "build", "compare", "release"]


@pytest.fixture(scope="module")
def dag() -> Any:
    return module.gold_warehouse()


def test_five_steps_in_one_line(dag: Any) -> None:
    assert sorted(dag.task_dict) == sorted(ORDER)
    for before, after in zip(ORDER, ORDER[1:], strict=False):
        assert after in dag.task_dict[before].downstream_task_ids
    # The load id goes to three steps, so load has three direct followers; nothing else branches.
    assert {t: sorted(dag.task_dict[t].upstream_task_ids) for t in ORDER} == {
        "gold": [], "load": ["gold"], "build": ["load"], "compare": ["build", "load"],
        "release": ["compare", "load"]}


def test_every_step_waits_until_all_before_it_were_successful(dag: Any) -> None:
    """The rule that keeps release from running after a failed comparison."""
    assert {t.trigger_rule.value for t in dag.tasks} == {"all_success"}


def test_tries_and_limits(dag: Any) -> None:
    assert {t: dag.task_dict[t].retries for t in ORDER} == {
        "gold": 2, "load": 2, "build": 2, "compare": 2, "release": 2}
    for t in dag.tasks:
        assert t.retry_delay >= timedelta(seconds=60)
        # Airflow's limit must leave time for verify's end, and for SIGTERM, 30 s and SIGKILL.
        assert t.execution_timeout >= timedelta(seconds=commands.WAIT_FOR_VERIFY_S
                                                + module.LIMITS[t.task_id] + commands.GRACE_S + 20)


def test_one_run_at_a_time_nothing_made_up_for_and_paused_at_first(dag: Any) -> None:
    assert (dag.max_active_runs, dag.catchup, dag.is_paused_upon_creation) == (1, False, True)
    assert "no meaning for the data" in dag.doc_md


@pytest.mark.parametrize("error, seen_by_airflow", [
    (commands.Refused("the marts are newer"), AirflowFailException),
    (commands.Failed("exit 1"), commands.Failed)])
def test_only_a_refusal_ends_the_tries(error: Exception, seen_by_airflow: type[Exception],
                                       monkeypatch: pytest.MonkeyPatch) -> None:
    """Airflow tries again after every exception but AirflowFailException."""
    def fails(*_: Any) -> list[str]:
        raise error

    monkeypatch.setattr(module, "run_command", fails)
    with pytest.raises(Exception, match=str(error)) as seen:
        module.run("build", 7)
    assert type(seen.value) is seen_by_airflow
    assert issubclass(AirflowFailException, Exception)
    assert not issubclass(commands.Failed, AirflowFailException)


@pytest.mark.parametrize("line, again", [
    ('COMPARE {"differences": 1, "status": "failed"}', False),
    ('COMPARE {"status": "busy", "why": "another warehouse run is working"}', True),
    ('COMPARE {"error": "OperationalError", "status": "failed"}', True),
    ("Killed", True)])
def test_a_difference_is_never_compared_again_but_a_busy_lock_is_no_answer(
        line: str, again: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    def fails(*_: Any) -> list[str]:
        raise commands.Failed(f"exit 1: {line}", line)

    monkeypatch.setattr(module, "run_command", fails)
    with pytest.raises(commands.Failed if again else AirflowFailException):
        module.run("compare", 7)


def test_a_task_ties_itself_to_airflows_process_before_it_starts_the_command(
        monkeypatch: pytest.MonkeyPatch) -> None:
    order: list[str] = []
    monkeypatch.setattr(module, "die_with_parent", lambda: order.append("tied"))
    monkeypatch.setattr(module, "run_command", lambda *_: order.append("command"))
    module.run("build", 7)
    assert order == ["tied", "command"]


def test_every_step_holds_the_lock_that_verify_wants(monkeypatch: pytest.MonkeyPatch,
                                                     tmp_path: Path) -> None:
    """Also gold: it knows no Postgres, so only the lock keeps verify out while it works (D7.4)."""
    held: list[int] = []
    lock = tmp_path / "heavy.lock"
    monkeypatch.delenv("VALKYRIE_LAKE", raising=False)
    monkeypatch.setattr(module, "never_next_to_verify",
                        lambda: commands.never_next_to_verify(path=lock))
    monkeypatch.setattr(module, "run_command", lambda *_: held.append(subprocess.run(
        ["flock", "--nonblock", str(lock), "true"], check=False).returncode))
    for step in ORDER:
        module.run(step, *([7] if step in ORDER[2:] else []))
        assert subprocess.run(["flock", "--nonblock", str(lock), "true"], check=False
                              ).returncode == 0, "the lock is not given back"
    assert held == [1] * len(ORDER)


def test_gold_is_refused_next_to_another_lake(monkeypatch: pytest.MonkeyPatch) -> None:
    """A test on the fixture lake once started a real gold step (WHAT_BROKE)."""
    ran: list[Any] = []
    monkeypatch.setattr(module, "run_command", lambda command, _limit: ran.append(command))
    monkeypatch.setenv("VALKYRIE_LAKE", "/tmp/a fixture")
    with pytest.raises(AirflowFailException, match="only be made on the live lake"):
        module.run("gold")
    assert ran == []
    monkeypatch.delenv("VALKYRIE_LAKE")
    module.run("gold")
    assert ran == [module.gold_command()]


def test_the_file_does_no_work_while_airflow_reads_it() -> None:
    """Airflow reads the file every few seconds. Only definitions may stand on its top level."""
    allowed = (ast.Import, ast.ImportFrom, ast.FunctionDef, ast.Assign, ast.Expr)
    tree = ast.parse((DAGS / "gold_warehouse.py").read_text(encoding="utf-8"))
    assert all(isinstance(n, allowed) for n in tree.body)
    calls = [ast.unparse(n) for n in tree.body if isinstance(n, ast.Expr)
             and not isinstance(n.value, ast.Constant)]
    assert calls == ["gold_warehouse()"]
