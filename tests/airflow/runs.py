"""Real runs of the DAG in a real Airflow, on the fixture lake and in a scratch database (D7.2).

Not a test_*.py file: it starts Airflow's three services, so `make airflow-stop` comes first.

    make test-airflow-runs

Airflow gets a folder, a database and a port of its own, so your own Airflow keeps its history.
The step `gold` is marked as done by hand here: it works on the live lake only, and it refuses if
the other steps read another one. Those four are the real commands."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg import sql

from airflow import service
from tests.unit.test_verify_lock import Verify
from tests.warehouse.builds import snapshot
from tests.warehouse.conftest import scratch_database
from tests.warehouse.lakes import lake_at
from tests.warehouse.pipelines import execute, query, status
from warehouse.config import WarehouseConfig
from warehouse.dbt_run import ROOT

DAG = "gold_warehouse"
LAST_STATES = {"success", "failed", "upstream_failed", "skipped"}
AGAIN = "up_for_retry"


class Airflow:
    """Its web interface, as the page uses it."""

    def __init__(self, port: int, password: str, env: dict[str, str]) -> None:
        self.base = f"http://127.0.0.1:{port}"
        self.env = env                                  # what `make("up", ...)` needs
        self.token = ""
        self.token = self.call("POST", "/auth/token", {"username": "admin", "password": password}
                               )["access_token"]

    def call(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        request = urllib.request.Request(
            self.base + path, method=method, data=json.dumps(body).encode() if body else None,
            headers={"Content-Type": "application/json", "Authorization": f"Bearer {self.token}"})
        try:
            with urllib.request.urlopen(request, timeout=30) as answer:
                return dict(json.loads(answer.read() or b"{}"))
        except urllib.error.HTTPError as exc:
            raise AssertionError(f"{method} {path}: {exc.code} {exc.read()[:500]!r}") from exc

    def tasks(self, run: str) -> dict[str, dict[str, Any]]:
        found = self.call("GET", f"/api/v2/dags/{DAG}/dagRuns/{run}/taskInstances")
        return {t["task_id"]: t for t in found["task_instances"]}

    def states(self, run: str) -> dict[str, str]:
        return {name: t["state"] for name, t in self.tasks(run).items()}

    def scheduling(self, state: str) -> None:
        self.call("PATCH", f"/api/v2/dags/{DAG}", {"scheduling_state": state})

    def create(self, run: str) -> None:
        """A new run whose gold step counts as done. The DAG is paused, so nothing starts yet."""
        self.scheduling("paused")
        self.call("POST", f"/api/v2/dags/{DAG}/dagRuns", {"dag_run_id": run, "logical_date": None})
        until(f"{run} has its tasks", lambda: "gold" in self.tasks(run))
        self.call("PATCH", f"/api/v2/dags/{DAG}/dagRuns/{run}/taskInstances/gold",
                  {"new_state": "success"})

    def start(self, run: str) -> None:
        """"Draining": only the runs that are there go on. A DAG that is simply switched on starts
        its last missed 03:00 as well, and that run's gold step."""
        self.create(run)
        self.scheduling("draining")

    def wait(self, run: str, task: str) -> str:
        """The task's state once a try has ended: also "up_for_retry"."""
        def ended() -> str | None:
            state = self.states(run)[task]
            return state if state in LAST_STATES | {AGAIN} else None

        return str(until(f"{task} of {run} ended", ended))

    def tries(self, run: str, task: str) -> list[str]:
        found = self.call("GET", f"/api/v2/dags/{DAG}/dagRuns/{run}/taskInstances/{task}/tries")
        return [t["state"] for t in found["task_instances"]]

    def log(self, run: str, task: str, number: int) -> str:
        """What the page shows of one try."""
        path = f"/api/v2/dags/{DAG}/dagRuns/{run}/taskInstances/{task}/logs/{number}"
        return json.dumps(self.call("GET", f"{path}?full_content=true"), ensure_ascii=False)


def until(what: str, ready: Any, limit_s: float = 150) -> Any:
    end = time.monotonic() + limit_s
    while time.monotonic() < end:
        if answer := ready():
            return answer
        time.sleep(0.5)
    raise AssertionError(f"not within {limit_s:.0f} s: {what}")


def make(command: str, env: dict[str, str]) -> None:
    r = subprocess.run([sys.executable, "-m", "airflow.service", command], cwd=ROOT, text=True,
                       capture_output=True, env={**os.environ, **env}, check=False)
    assert r.returncode == 0, r.stdout + r.stderr


@pytest.fixture(scope="module")
def db() -> Iterator[dict[str, Any]]:
    with scratch_database() as args:
        yield args


@pytest.fixture(scope="module")
def lake(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Its newest gold run is run 2; `newer(lake)` lets run 3 finish."""
    return lake_at(2, tmp_path_factory.mktemp("lake"))


def newer(lake: Path) -> None:
    for f in (lake_at(3, lake.parent) / "gold/_runs/_delta_log").glob("*.json"):
        shutil.copyfile(f, lake / "gold/_runs/_delta_log" / f.name)


@pytest.fixture(scope="module")
def airflow(db: dict[str, Any], lake: Path, tmp_path_factory: pytest.TempPathFactory
            ) -> Iterator[Airflow]:
    for name in service.SERVICES:
        state = service.systemctl("is-active", service.unit(name), check=False)
        assert state != "active", "your own Airflow is running: make airflow-stop first"
    own = f"airflow_test_{os.getpid()}"
    home = tmp_path_factory.mktemp("airflow")
    env = {"VALKYRIE_AIRFLOW_HOME": str(home), "VALKYRIE_AIRFLOW_PORT": "8081",
           "VALKYRIE_AIRFLOW_DB": own, "VALKYRIE_LAKE": str(lake), "WAREHOUSE_DB": db["dbname"],
           # Not the laptop's own lock: a real verify would make these runs wait.
           "VALKYRIE_HEAVY_LOCK": str(home / "state" / "heavy.lock")}
    try:
        make("up", env)
        password = json.loads((home / service.page_password_file().name).read_text())["admin"]
        a = Airflow(8081, password, env)
        until("Airflow has read the DAG", lambda: any(
            d["dag_id"] == DAG for d in a.call("GET", "/api/v2/dags")["dags"]))
        yield a
    finally:
        make("stop", env)
        with psycopg.connect(**WarehouseConfig.load().connect_args("postgres"),
                             autocommit=True) as conn:
            for kind in ("database", "role"):
                conn.execute(sql.SQL(f"drop {kind} if exists {{}}").format(sql.Identifier(own)))


def test_two_runs_then_an_old_build_is_refused_after_one_try(airflow: Airflow, lake: Path,
                                                             db: dict[str, Any]) -> None:
    """P5 of the plan. Run 1 loads the old cut, run 2 the new one. Then run 1's build again: it
    would build load 1 over load 2."""
    done = dict.fromkeys(("gold", "load", "build", "compare", "release"), "success")
    for number, change in ((1, lambda _: None), (2, newer)):
        change(lake)
        airflow.start(f"run{number}")
        assert airflow.wait(f"run{number}", "release") == "success", airflow.states(
            f"run{number}")
        assert airflow.states(f"run{number}") == done
        assert status(db) == (number, True, number)
    before = snapshot(db)
    assert airflow.tries("run1", "build") == ["success"]

    airflow.call("POST", f"/api/v2/dags/{DAG}/clearTaskInstances",
                 {"dry_run": False, "dag_run_id": "run1", "task_ids": ["build"],
                  "only_failed": False})
    airflow.scheduling("draining")
    until("the old build is no longer successful",
          lambda: airflow.states("run1")["build"] != "success")
    assert airflow.wait("run1", "build") == "failed"           # and not up_for_retry
    assert airflow.tries("run1", "build") == ["success", "failed"]
    assert snapshot(db) == before and status(db) == (2, True, 2)


def test_verify_and_a_step_never_run_side_by_side(airflow: Airflow, db: dict[str, Any],
                                                  tmp_path: Path) -> None:
    """P9. The real `make verify` with a stand-in for its Spark container. In real life Postgres is
    stopped while verify runs; here it is up, so only the lock is left to do it."""
    verify = Verify(tmp_path)
    verify.lock = Path(airflow.env["VALKYRIE_HEAVY_LOCK"])

    def says(step: str, words: str) -> bool:
        """A task that has not started has no log yet."""
        return airflow.states("p9")[step] == "running" and words in airflow.log("p9", step, 1)

    try:
        running = verify.running()
        loads = query(db, "select count(*) as n from raw.loads")
        airflow.start("p9")
        until("the load waits", lambda: says("load", "waits until make verify has ended"))
        time.sleep(3)
        assert airflow.states("p9")["load"] == "running" and running.poll() is None
        assert "$ " not in airflow.log("p9", "load", 1)        # no command started
        assert query(db, "select count(*) as n from raw.loads") == loads
        verify.may_end()
        assert running.wait(20) == 0

        until("the build's command runs", lambda: says("build", "$ "))
        again = verify.start()
        _, why = again.communicate(timeout=20)
        assert airflow.states("p9")["build"] == "running"      # it was still at work
        assert again.returncode == 2 and "refused: a step of the DAG gold_warehouse" in why
    finally:
        verify.end_all()                                       # or the next test's run would wait
    assert airflow.wait("p9", "release") == "success"
    assert {t["try_number"] for t in airflow.tasks("p9").values()} <= {0, 1}
    assert status(db) == (2, True, 2)


def test_marts_that_differ_from_gold_are_never_released(airflow: Airflow, db: dict[str, Any]
                                                        ) -> None:
    """P6. The row is changed in the moment between build and compare: by a trigger on the note
    that the build step leaves behind when it is done."""
    execute(db, "create function public.change_a_row() returns trigger language plpgsql as $$ "
                "begin update marts.fct_match set n_events = n_events + 1 where match_id = "
                "(select min(match_id) from marts.fct_match); return null; end $$")
    execute(db, "create trigger change_a_row after update of built_at on ops.builds "
                "for each row execute function public.change_a_row()")
    released = query(db, "select count(*) as n from ops.releases")
    airflow.start("run3")
    assert airflow.wait("run3", "compare") == "failed"         # never tried again
    release = airflow.wait("run3", "release")
    assert status(db) == (2, False, 2)                         # a reader sees "not released"
    assert query(db, "select count(*) as n from ops.releases") == released
    assert release == "upstream_failed"                        # the step never started
    assert airflow.tries("run3", "compare") == ["failed"]
    assert airflow.states("run3")["build"] == "success"
