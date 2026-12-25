"""Kills of a real Airflow in the middle of real DAG runs, on the fixture lake and in scratch
databases (D7.3). Not a test_*.py file: it stops and kills valkyrie-postgres.

    make airflow-stop && make test-airflow-kills          about 31 min; mains power, or it sleeps

Each case starts with load 1 released and one newer cut in the lake. The DAG loads it, and at a
moment that pg_stat_activity proves (a trigger makes that statement take 25 s) something is killed.
Nobody helps afterwards, except where Postgres or the whole laptop was off: then only the documented
start commands run. Then:

    no process of the killed try is left after 5 s
    ops.status told the truth in between, and says "released" at the end
    E1 to E5 of Phase 6, and one row per load
    never two builds at the same time, seen by a watcher that looks ten times a second

One line per case says what the kill left and how long it took to heal."""

from __future__ import annotations

import contextlib
import json
import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from datetime import datetime
from pathlib import Path
from typing import Any

import psycopg
import pytest

from airflow import service
from tests.airflow.runs import AGAIN, DAG, Airflow, airflow, db, make  # noqa: F401  (fixtures)
from tests.processes import gone
from tests.warehouse.builds import build, snapshot
from tests.warehouse.checks import e1_problems, e2_problems, gold_table, rows, table_problems
from tests.warehouse.conftest import scratch_database
from tests.warehouse.kill_points import CONTAINER, kill_postgres, session, start_postgres
from tests.warehouse.lakes import FIXTURE, RUNS, lake_at
from tests.warehouse.pipelines import (
    OUR_ADVISORY_LOCKS,
    execute,
    pipeline,
    query,
    status,
    without_load_ids,
)
from warehouse.config import WarehouseConfig
from warehouse.dbt_run import DBT, PROJECT, ROOT
from warehouse.loader.gold_runs import run_by_id

SEEDS = PROJECT / "seeds"                              # the DAG builds with the real ones
STEPS = ("gold", "load", "build", "compare", "release")
GONE_WITHIN_S = 5
SLEEP_S = 90                                           # P10: longer than the heartbeat limit
AWAY_S = 30                                            # P3: longer than three signs of life
HEALED_WITHIN_S = 240                                  # nobody helps, and it still ends by then


# --- looking --------------------------------------------------------------------------------
def soon(what: str, ready: Callable[[], Any], limit_s: float = 60, every_s: float = 0.2) -> Any:
    """Waits. A page or a Postgres that is away counts as "not yet"."""
    end, last = time.monotonic() + limit_s, ""
    while time.monotonic() < end:
        try:
            if answer := ready():
                return answer
        except (OSError, AssertionError, psycopg.Error) as exc:
            last = f" ({type(exc).__name__}: {str(exc)[:200]})"
        time.sleep(every_s)
    raise AssertionError(f"not within {limit_s:.0f} s: {what}{last}")


def command_line(pid: int) -> str:
    try:
        return Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ").decode()
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return ""


def parent(pid: int) -> int:
    return int(Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[1])


def dbt_builds() -> list[int]:
    """Every dbt of this checkout, whoever started it."""
    return [int(p.name) for p in Path("/proc").iterdir() if p.name.isdigit()
            and str(DBT) in command_line(int(p.name))]


def scheduler() -> int:
    return int(service.systemctl("show", service.unit("scheduler"), "-P", "MainPID"))


def chain() -> dict[str, int]:
    """The running try's processes, from the bottom up, checked at both ends."""
    [dbt] = dbt_builds()
    command = parent(dbt)
    task = parent(command)
    supervisor = parent(task)
    assert "warehouse.pipeline build" in command_line(command), command_line(command)
    assert parent(supervisor) == scheduler() and task != supervisor
    return {"supervisor": supervisor, "task": task, "command": command, "dbt": dbt}


def cgroup() -> Path:
    return Path("/sys/fs/cgroup" + service.systemctl("show", service.SLICE, "-P", "ControlGroup"))


def all_of_airflow() -> set[int]:
    """The three services and everything that they started."""
    return {int(x) for f in cgroup().rglob("cgroup.procs") for x in f.read_text().split()}


class Watcher(threading.Thread):
    """How many builds ran at the same time, at most."""

    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.most, self.looks, self.ends = 0, 0, threading.Event()

    def run(self) -> None:
        while not self.ends.wait(0.1):
            self.most, self.looks = max(self.most, len(dbt_builds())), self.looks + 1


# --- the state before each case ---------------------------------------------------------------
def admin(*statements: str) -> None:
    with psycopg.connect(**WarehouseConfig.load().connect_args("postgres"), autocommit=True) as c:
        for statement in statements:
            c.execute(statement)                                   # type: ignore[arg-type]


def set_cut(lake: Path, cut: int) -> None:
    """The lake's newest gold run is run `cut` from now on."""
    for source in (FIXTURE / RUNS / "_delta_log").glob("*.json"):
        target = lake / RUNS / "_delta_log" / source.name
        target.unlink(missing_ok=True)
        if int(source.stem) <= 2 * cut:
            target.write_bytes(source.read_bytes())


@pytest.fixture(scope="module")
def lake(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The lake that the DAG reads. `airflow` takes this one, not the one of runs.py."""
    return lake_at(3, tmp_path_factory.mktemp("lake"))


@pytest.fixture(scope="module")
def released_before(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Any]]:
    """Load 1: cut 2, built with the real seeds and released."""
    tmp = tmp_path_factory.mktemp("before")
    with scratch_database() as args:
        r = pipeline(args, lake_at(2, tmp), tmp, seeds=SEEDS)
        assert r.code == 0, r
        yield args


@pytest.fixture(autouse=True)
def fresh(airflow: Airflow, db: dict[str, Any], lake: Path,  # noqa: F811
          released_before: dict[str, Any]) -> Iterator[None]:
    """The same database name for every case, because Airflow keeps its settings; new contents."""
    set_cut(lake, 3)
    copy_database(db, released_before["dbname"])
    yield
    airflow.scheduling("paused")
    found = airflow.call("GET", f"/api/v2/dags/{DAG}/dagRuns?limit=100")["dag_runs"]
    for run in found:                                 # only after a case that failed
        if run["state"] in ("running", "queued"):
            airflow.call("PATCH", f"/api/v2/dags/{DAG}/dagRuns/{run['dag_run_id']}",
                         {"state": "failed"})
    soon("no build is left", lambda: not dbt_builds())


def copy_database(db: dict[str, Any], template: str | None) -> None:  # noqa: F811
    """The checkpoint is for the cases that kill Postgres. Without one, a copied sequence can give
    out the same number again after a crash. Only a copy does that; the real database is none."""
    source = f" template {template}" if template else ""
    admin(f"drop database if exists {db['dbname']} with (force)",
          f"create database {db['dbname']}{source}", "checkpoint")


def make_slow(db: dict[str, Any], table: str) -> None:  # noqa: F811
    """The next statement that writes to this table takes 25 s before it writes."""
    execute(db, "create function public.take_time() returns trigger language plpgsql as $$ "
                "begin perform pg_sleep(25); return null; end $$")
    execute(db, f"create trigger take_time before insert on {table} for each statement "
                "execute function public.take_time()")


def make_quick(db: dict[str, Any]) -> None:  # noqa: F811
    """No lock on the table: a killed session may still have one."""
    execute(db, "create or replace function public.take_time() returns trigger language plpgsql "
                "as $$ begin return null; end $$")


def in_the_middle_of(db: dict[str, Any], app: str, words: str) -> None:  # noqa: F811
    soon(f"{app} is at work on {words}", lambda: [
        s for s in session(db, app) if s["wait_event"] == "PgSleep" and words in s["query"]], 120)


def building(airflow: Airflow, db: dict[str, Any], run: str) -> dict[str, int]:  # noqa: F811
    """Starts a run and comes back when dbt has deleted the old rows of the second fact and has
    not written the new ones. The first fact is new already."""
    make_slow(db, "marts.fct_player_match")
    airflow.start(run)
    in_the_middle_of(db, "dbt", "fct_player_match")
    assert status(db) == (2, False, 2)                 # a reader sees "not released"
    return chain()


# --- what must be true afterwards ---------------------------------------------------------------
def seconds(text: str) -> float:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()


def tries(airflow: Airflow, run: str, task: str) -> list[dict[str, Any]]:  # noqa: F811
    path = f"/api/v2/dags/{DAG}/dagRuns/{run}/taskInstances/{task}/tries"
    return list(airflow.call("GET", path)["task_instances"])


def run_state(airflow: Airflow, run: str) -> str:  # noqa: F811
    return str(airflow.call("GET", f"/api/v2/dags/{DAG}/dagRuns/{run}")["state"])


def ended(airflow: Airflow, run: str, limit_s: float = HEALED_WITHIN_S) -> str:  # noqa: F811
    return str(soon(f"{run} ended", lambda: (s := run_state(airflow, run)) in
                    ("success", "failed") and s, limit_s, 1))


def proofs(db: dict[str, Any], lake: Path, tmp: Path, load_id: int = 2) -> None:  # noqa: F811
    """E1 to E5. kill_points.heals has the same list after a run of its own; here Airflow did it."""
    assert status(db) == (load_id, True, load_id)
    got = snapshot(db)
    with psycopg.connect(**db, autocommit=True, options="-c timezone=UTC") as conn:
        assert e1_problems(conn, lake) == []
        assert e2_problems(conn) == []                 # one row per load, ids 1, 2, ...
        run = run_by_id(lake / RUNS, rows(conn, "select max(gold_run_id) as r from raw.loads"
                                          )[0]["r"])
    for gold, mart, key in (                                                          # E3
            ("match_results", "fct_match", ("match_id",)),
            ("champion_patch_stats", "champion_patch_stats", ("champion_id", "patch_version"))):
        want = gold_table(lake, gold, run[f"{gold}_version"])
        assert want and table_problems(gold, want, got[mart], key) == []
    assert query(db, "select * from ops.releases as r join ops.builds as b "
                     "on r.build_id = b.build_id where not coalesce(b.equal, false)") == []
    assert build(db, tmp / "full", "full_", seeds=SEEDS) == {}                        # E4
    assert without_load_ids(got) == without_load_ids(snapshot(db, "full_"))
    soon("no session is left", lambda: [s for a in ("dbt", "warehouse", "warehouse-loader")
                                        for s in session(db, a)] == [], 10)           # E5
    assert query(db, OUR_ADVISORY_LOCKS) == []
    assert query(db, "select relname from pg_class where relpersistence = 't'") == []
    assert query(db, "select tablename from pg_tables where schemaname = 'marts' "
                     "and tablename like '%\\_\\_dbt\\_%'") == []


@pytest.fixture
def watcher() -> Iterator[Watcher]:
    w = Watcher()
    w.start()
    yield w
    w.ends.set()
    w.join(5)


@pytest.fixture
def say(request: pytest.FixtureRequest, capsys: pytest.CaptureFixture[str]
        ) -> Callable[..., None]:
    def line(**facts: Any) -> None:
        with capsys.disabled():
            print(f"\nKILL {json.dumps({'case': request.node.name[5:], **facts})}", flush=True)
    return line


def healed(airflow: Airflow, db: dict[str, Any], lake: Path, tmp: Path,  # noqa: F811
           watcher: Watcher, run: str, since: float, task: str = "build",
           limit_s: float = HEALED_WITHIN_S) -> dict[str, Any]:
    """The run ends well without help. Returns how, and how long that took from `since` on."""
    assert ended(airflow, run, limit_s) == "success", airflow.states(run)
    watcher.ends.set()
    watcher.join(5)
    assert (watcher.most, watcher.looks > 100) == (1, True)
    proofs(db, lake, tmp)
    found = tries(airflow, run, task)
    end = seconds(tries(airflow, run, "release")[-1]["end_date"])
    return {"tries": [t["state"] for t in found], "healed_after_s": round(end - since, 1),
            "next_try_after_s": round(seconds(found[-1]["start_date"]) - since, 1)}


# --- P1 and P7: every level of one try ----------------------------------------------------------
@pytest.mark.parametrize("level", ["supervisor", "task", "command", "dbt"])
def test_p1_build_killed(level: str, airflow: Airflow, db: dict[str, Any],  # noqa: F811
                         lake: Path, tmp_path: Path, watcher: Watcher, say: Any) -> None:
    """`dbt` is P7 of the plan too: a failure that heals."""
    run = f"p1_{level}"
    pids = building(airflow, db, run)
    names = list(pids)
    os.kill(pids[level], signal.SIGKILL)
    killed = time.time()
    # Killed below the supervisor: it lives on, and waits for the next task.
    ours = names if level == "supervisor" else names[1:]
    soon(f"no process of the try is left of {ours}", lambda: all(gone(pids[n]) for n in ours),
         GONE_WITHIN_S, 0.05)
    gone_after = round(time.time() - killed, 1)
    assert status(db) == (2, False, 2)
    make_quick(db)
    how = healed(airflow, db, lake, tmp_path, watcher, run, killed)
    assert how["tries"] == ["failed", "success"] and how["next_try_after_s"] >= 60
    say(gone_after_s=gone_after, **how)


# --- P2: the scheduler --------------------------------------------------------------------------
def test_p2_scheduler_killed_during_the_load(airflow: Airflow, db: dict[str, Any],  # noqa: F811
                                             lake: Path, tmp_path: Path, watcher: Watcher,
                                             say: Any) -> None:
    make_slow(db, "raw.events")
    airflow.start("p2")
    in_the_middle_of(db, "warehouse", "copy raw.events")
    [command] = [p for p in all_of_airflow() if "warehouse.pipeline load" in command_line(p)]
    old = scheduler()
    os.kill(old, signal.SIGKILL)
    killed = time.time()
    soon("the load is gone", lambda: gone(command), GONE_WITHIN_S, 0.05)
    gone_after = round(time.time() - killed, 1)
    make_quick(db)
    assert status(db) == (1, True, 1)                  # nothing of the load was kept
    soon("systemd started it again", lambda: scheduler() not in (0, old))
    back = round(time.time() - killed, 1)
    how = healed(airflow, db, lake, tmp_path, watcher, "p2", killed, "load")
    say(gone_after_s=gone_after, scheduler_back_after_s=back, **how)


def test_p11b_the_whole_scheduler_service_killed(airflow: Airflow, db: dict[str, Any],  # noqa: F811
                                                 lake: Path, tmp_path: Path, watcher: Watcher,
                                                 say: Any) -> None:
    """The scheduler, its workers and the try, all at once: nobody can report anything. systemd is
    back after 5 s, so the new scheduler's first look for lost tasks comes too early (the old one
    counts as alive for 30 s). Its second look has to come soon. In a real power cut the start takes
    longer than 30 s, and the first look finds the task."""
    pids = building(airflow, db, "p11b")
    old, killed = scheduler(), time.time()
    service.systemctl("kill", "--kill-whom=all", "--signal=KILL", service.unit("scheduler"))
    soon("no process of the try is left", lambda: all(map(gone, pids.values())), GONE_WITHIN_S,
         0.05)
    gone_after = round(time.time() - killed, 1)
    make_quick(db)
    soon("systemd started it again", lambda: scheduler() not in (0, old))
    back = round(time.time() - killed, 1)
    how = healed(airflow, db, lake, tmp_path, watcher, "p11b", killed)
    assert how["tries"] == ["failed", "success"]
    say(gone_after_s=gone_after, scheduler_back_after_s=back, **how)


# --- P3, P10, P11: Postgres, sleep, power -------------------------------------------------------
def nobody_else_uses_postgres(db: dict[str, Any], airflow: Airflow) -> None:  # noqa: F811
    """Before Postgres is killed: another terminal's tests would die with it."""
    mine = [db["dbname"], airflow.env["VALKYRIE_AIRFLOW_DB"], "postgres"]
    with psycopg.connect(**WarehouseConfig.load().connect_args("postgres")) as conn:
        others = conn.execute("select datname, application_name from pg_stat_activity where "
                              "datname <> all(%s)", (mine,)).fetchall()
    assert others == [], "somebody else uses Postgres now, so it is not killed"


def test_p3_postgres_killed(airflow: Airflow, db: dict[str, Any], lake: Path,  # noqa: F811
                            tmp_path: Path, watcher: Watcher, say: Any) -> None:
    """It holds both databases. Somebody starts it again after 30 s, as documented."""
    pids = building(airflow, db, "p3")
    nobody_else_uses_postgres(db, airflow)
    killed = time.time()
    try:
        kill_postgres()
        time.sleep(AWAY_S)
    finally:
        start_postgres(killed)
    back = time.time()
    make_quick(db)
    assert gone(pids["command"]) and gone(pids["dbt"])
    assert status(db) == (2, False, 2)
    how = healed(airflow, db, lake, tmp_path, watcher, "p3", back)
    assert how["tries"] == ["failed", "success"]
    say(postgres_away_s=round(back - killed, 1), counted_from="Postgres is back", **how)


def send(pids: set[int], which: signal.Signals) -> None:
    for pid in pids:
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, which)


def freeze() -> set[int]:
    """SIGSTOP for all of Airflow and its commands: again, until no new process appeared."""
    done: set[int] = set()
    while new := all_of_airflow() - done:
        send(new, signal.SIGSTOP)
        done |= new
    return done


def docker(*args: str) -> None:
    subprocess.run(["docker", *args], check=True, capture_output=True)


@pytest.mark.parametrize("wakes", ["together", "task_last"])
def test_p10_the_laptop_sleeps(wakes: str, airflow: Airflow, db: dict[str, Any],  # noqa: F811
                               lake: Path, tmp_path: Path, watcher: Watcher, say: Any) -> None:
    """`together`: it is open who comes first, the task's sign of life or the scheduler's check.
    `task_last` is the worse order: the scheduler calls the try dead while its build is still
    there. Then the build has to end before the next one starts.

    Two or three tries. The scheduler was silent too, so two of its checks fire in the same second:
    "this task gives no sign of life" (next try after 60 s) and "I was dead myself, so my tasks are
    lost" (next try at once). In the second case the next try may meet the old build: "busy"."""
    run = f"p10_{wakes}"
    pids = building(airflow, db, run)
    nobody_else_uses_postgres(db, airflow)
    late = set(pids.values()) if wakes == "task_last" else set()
    frozen: set[int] = set()
    try:
        frozen = freeze()
        docker("pause", CONTAINER)
        time.sleep(SLEEP_S)
    finally:
        docker("unpause", CONTAINER)
        send(frozen - late, signal.SIGCONT)
        awake = time.time()
        try:
            if late:
                soon("the scheduler calls the try dead",
                     lambda: airflow.states(run)["build"] == AGAIN, 45)
        finally:
            send(late, signal.SIGCONT)
    late_woke = time.time()
    if late:
        ours = [pids[n] for n in ("task", "command", "dbt")]
        soon("no process of the dead try is left", lambda: all(map(gone, ours)), GONE_WITHIN_S,
             0.05)
    gone_after = round(time.time() - late_woke, 1)
    make_quick(db)
    how = healed(airflow, db, lake, tmp_path, watcher, run, awake)
    if len(how["tries"]) == 3:
        assert "another warehouse run is working" in airflow.log(run, "build", 2)
    assert how["tries"] in (["failed", "success"], ["failed", "failed", "success"])
    if late:
        how["dead_try_gone_after_s"] = gone_after
    say(counted_from="everything is awake", **how)


def test_p10b_only_the_task_hangs(airflow: Airflow, db: dict[str, Any], lake: Path,  # noqa: F811
                                  tmp_path: Path, watcher: Watcher, say: Any) -> None:
    """The scheduler is well, so only the missing sign of life tells it that something is wrong:
    after 60 s, not after Airflow's 300."""
    pids = building(airflow, db, "p10b")
    try:
        send(set(pids.values()), signal.SIGSTOP)
        stopped = time.time()
        soon("the scheduler calls the try dead",
             lambda: airflow.states("p10b")["build"] == AGAIN, 100)
        dead = time.time()
    finally:
        send(set(pids.values()), signal.SIGCONT)
    soon("no process of the dead try is left", lambda: all(
        gone(pids[n]) for n in ("task", "command", "dbt")), GONE_WITHIN_S, 0.05)
    make_quick(db)
    how = healed(airflow, db, lake, tmp_path, watcher, "p10b", dead)
    assert how["tries"] == ["failed", "success"]
    say(called_dead_after_s=round(dead - stopped, 1), counted_from="it was called dead", **how)


def test_p11_the_power_goes_off(airflow: Airflow, db: dict[str, Any], lake: Path,  # noqa: F811
                                tmp_path: Path, watcher: Watcher, say: Any) -> None:
    building(airflow, db, "p11")
    nobody_else_uses_postgres(db, airflow)
    group, killed = cgroup(), time.time()
    postgres = threading.Thread(target=kill_postgres)
    try:
        postgres.start()
        (group / "cgroup.kill").write_text("1")        # SIGKILL for all of them, at once
        airflow_off = time.time() - killed
        postgres.join(20)
        assert not postgres.is_alive() and time.time() - killed < 3 and airflow_off < 1
        # After a power cut systemd does not start them again after 5 s, as it does after a kill.
        for name in service.SERVICES:
            service.systemctl("stop", service.unit(name), check=False)
        service.systemctl("stop", service.SLICE, check=False)
        assert dbt_builds() == [] and scheduler() == 0
    finally:
        # `make airflow-up` is these two. The second one needs this test's settings, and Compose
        # must not see them: it would make another Postgres.
        start_postgres(killed)
        left = status(db)
        make_quick(db)
        make("up", airflow.env)
    up = time.time()
    assert left == (2, False, 2)
    how = healed(airflow, db, lake, tmp_path, watcher, "p11", up)
    assert how["tries"] == ["failed", "success"]
    say(start_commands_took_s=round(up - killed, 1), counted_from="Airflow is up again", **how)


def test_p11c_the_api_server_is_ready_last(airflow: Airflow, db: dict[str, Any],  # noqa: F811
                                            lake: Path, tmp_path: Path, watcher: Watcher,
                                            say: Any) -> None:
    """After a start the scheduler finds the lost task at once, and the task asks the API server
    before it does anything. In run 3 of P11 that server was not ready yet, and the try was lost.
    Here its port stays closed for 25 s after the scheduler is there (it is stopped before it can
    open it), so the task always meets a closed port."""
    building(airflow, db, "p11c")
    group, killed = cgroup(), time.time()
    (group / "cgroup.kill").write_text("1")
    for name in service.SERVICES:
        service.systemctl("stop", service.unit(name), check=False)
    service.systemctl("stop", service.SLICE, check=False)
    assert dbt_builds() == [] and scheduler() == 0
    make_quick(db)
    # The old scheduler has to count as dead, so that the new one's first look finds the task.
    time.sleep(max(0.0, killed + 35 - time.time()))
    starts = threading.Thread(target=make, args=("up", airflow.env))
    starts.start()
    try:
        api = int(soon("the API server's process is there", lambda: (p := service.systemctl(
            "show", service.unit("api-server"), "-P", "MainPID")) not in ("", "0") and p, 60, 0.02))
        os.kill(api, signal.SIGSTOP)
        try:
            soon("the scheduler is at work", scheduler)
            time.sleep(25)
        finally:
            os.kill(api, signal.SIGCONT)
        opened = time.time()
    finally:
        starts.join(150)
    assert not starts.is_alive()
    how = healed(airflow, db, lake, tmp_path, watcher, "p11c", opened)
    again = tries(airflow, "p11c", "build")[-1]
    say(counted_from="the API server may start", **how)
    assert how["tries"] == ["failed", "success"]
    # It was a try that had to wait: Airflow gave it to a worker while the port was closed.
    assert seconds(again["queued_when"]) < opened


# --- P4 and P8: twice, and two at once ----------------------------------------------------------
def test_p4_the_same_day_twice(airflow: Airflow, db: dict[str, Any], lake: Path,  # noqa: F811
                               tmp_path: Path, watcher: Watcher, say: Any) -> None:
    airflow.start("p4")
    assert ended(airflow, "p4") == "success"
    first, before = snapshot(db), query(db, "select * from raw.loads order by load_id")
    again = time.time()
    airflow.call("POST", f"/api/v2/dags/{DAG}/clearTaskInstances",
                 {"dry_run": False, "dag_run_id": "p4", "task_ids": list(STEPS[1:]),
                  "only_failed": False})
    airflow.scheduling("draining")
    soon("it started again", lambda: run_state(airflow, "p4") != "success")
    how = healed(airflow, db, lake, tmp_path, watcher, "p4", again)
    assert how["tries"] == ["success", "success"]
    assert snapshot(db) == first
    assert query(db, "select * from raw.loads order by load_id") == before
    assert query(db, "select load_id from ops.releases order by build_id") == \
        [{"load_id": 1}, {"load_id": 2}, {"load_id": 2}]
    say(second_run_s=how["healed_after_s"])


def test_p8_two_runs_together(airflow: Airflow, db: dict[str, Any], lake: Path,  # noqa: F811
                              tmp_path: Path, watcher: Watcher, say: Any) -> None:
    make_slow(db, "marts.fct_player_match")            # time enough for the other one
    airflow.create("p8_a")
    airflow.create("p8_b")
    started = time.time()
    airflow.scheduling("draining")
    in_the_middle_of(db, "dbt", "fct_player_match")
    states = sorted(run_state(airflow, r) for r in ("p8_a", "p8_b"))
    make_quick(db)
    assert [ended(airflow, r) for r in ("p8_a", "p8_b")] == ["success", "success"]
    spans = sorted((seconds(airflow.tasks(r)["load"]["start_date"]),
                    seconds(airflow.tasks(r)["release"]["end_date"])) for r in ("p8_a", "p8_b"))
    assert spans[1][0] >= spans[0][1]                  # one after the other
    assert states == ["queued", "running"]
    # Not gold: this test marks it as done, so it has no try.
    assert all(airflow.tasks(r)[step]["try_number"] == 1 for r in ("p8_a", "p8_b")
               for step in STEPS[1:])
    healed(airflow, db, lake, tmp_path, watcher, "p8_b", started)
    say(second_waited=states, both_done_after_s=round(spans[1][1] - started, 1))


# --- P12: a human in between --------------------------------------------------------------------
def by_hand(db: dict[str, Any], lake: Path) -> subprocess.Popen[str]:  # noqa: F811
    """What `make warehouse` runs, load to release. Not make itself: with this database's name in
    the environment, Compose would make another Postgres."""
    return subprocess.Popen(
        [sys.executable, "-m", "warehouse.pipeline", "all", "--lake", str(lake)], cwd=ROOT,
        env={**os.environ, "WAREHOUSE_DB": str(db["dbname"])}, text=True, stdout=subprocess.PIPE)


def result(human: subprocess.Popen[str]) -> tuple[int, dict[str, Any]]:
    """The exit code, and what the last step's line says."""
    out, _ = human.communicate(timeout=120)
    return human.returncode, json.loads(out.strip().splitlines()[-1].split(" ", 1)[1])


def refused_once(airflow: Airflow, run: str, why: str) -> dict[str, str]:  # noqa: F811
    """What the page shows of a run whose build was refused."""
    assert ended(airflow, run) == "failed"
    states = airflow.states(run)
    assert states == {"gold": "success", "load": "success", "build": "failed",
                      "compare": "upstream_failed", "release": "upstream_failed"}
    assert [t["state"] for t in tries(airflow, run, "build")] == ["failed"]
    log = airflow.log(run, "build", 1)
    assert "refused, so never tried again: " in log and why in log, log[-2000:]
    return states


def test_p12_human_while_a_step_runs(airflow: Airflow, db: dict[str, Any],  # noqa: F811
                                     lake: Path, tmp_path: Path, watcher: Watcher, say: Any
                                     ) -> None:
    building(airflow, db, "p12_step")
    started = time.time()
    code, last = result(by_hand(db, lake))
    assert (code, last["status"], last["why"]) == (
        1, "busy", "another warehouse run is working")
    assert status(db) == (2, False, 2)                 # the DAG's build goes on
    make_quick(db)
    how = healed(airflow, db, lake, tmp_path, watcher, "p12_step", started)
    assert how["tries"] == ["success"]
    say(turned_away="human, busy", exit=code, page=airflow.states("p12_step"))


@pytest.mark.parametrize("gold", ["same", "newer"])
def test_p12_human_between_two_steps(gold: str, airflow: Airflow, db: dict[str, Any],  # noqa: F811
                                     lake: Path, tmp_path: Path, watcher: Watcher, say: Any
                                     ) -> None:
    """Between load and build. `newer`: gold ran again meanwhile, so the human loads load 2."""
    run = f"p12_between_{gold}"
    if gold == "newer":
        set_cut(lake, 2)
        copy_database(db, None)                        # the DAG makes load 1
    airflow.start(run)
    soon("the load runs", lambda: airflow.states(run)["load"] in ("running", "success"), 60)
    airflow.scheduling("paused")                       # so the build waits
    assert airflow.wait(run, "load") == "success"
    if gold == "newer":
        set_cut(lake, 3)
    code, last = result(by_hand(db, lake))
    assert (code, last["status"], last["load_id"]) == (0, "released", 2)
    marts = snapshot(db)
    assert airflow.states(run)["build"] not in ("running", "success", "failed")
    airflow.scheduling("draining")
    if gold == "same":
        healed(airflow, db, lake, tmp_path, watcher, run, time.time())
        assert snapshot(db) == marts
        assert query(db, "select count(*) as n from ops.releases where load_id = 2") == [{"n": 2}]
        say(turned_away="nobody", exit=code, page=airflow.states(run))
        return
    page = refused_once(airflow, run, "the marts were built for load 2 already, load 1 is older")
    assert snapshot(db) == marts and watcher.most <= 1
    proofs(db, lake, tmp_path)                         # the human's release stands
    say(turned_away="DAG, refused", exit=2, page=page)


def test_p12_human_still_at_work_when_a_step_starts(airflow: Airflow,  # noqa: F811
                                                    db: dict[str, Any], lake: Path,  # noqa: F811
                                                    tmp_path: Path, watcher: Watcher, say: Any
                                                    ) -> None:
    """The DAG's step ends "busy" and is tried again after 60 s (D7.2b)."""
    airflow.start("p12_busy")
    soon("the load runs", lambda: airflow.states("p12_busy")["load"] in ("running", "success"), 60)
    airflow.scheduling("paused")
    assert airflow.wait("p12_busy", "load") == "success"
    make_slow(db, "marts.fct_player_match")
    human = by_hand(db, lake)
    in_the_middle_of(db, "dbt", "fct_player_match")
    airflow.scheduling("draining")
    busy = time.time()
    assert airflow.wait("p12_busy", "build") == AGAIN
    page = airflow.states("p12_busy")
    log = airflow.log("p12_busy", "build", 1)
    assert "exit 1: BUILD " in log and "another warehouse run is working" in log, log[-2000:]
    make_quick(db)
    code, last = result(human)
    assert (code, last["status"]) == (0, "released")
    how = healed(airflow, db, lake, tmp_path, watcher, "p12_busy", busy)
    assert how["tries"] == ["failed", "success"]
    say(turned_away="DAG, busy", exit=1, page_meanwhile=page,
        page=airflow.states("p12_busy"), **how)
