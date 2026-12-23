"""SIGKILL at known moments of `make warehouse` (plan section 11, D6.6). Not a test_*.py file: it
kills valkyrie-postgres, so it never runs next to other tests.

    make test-warehouse-kills                        K1 to K10 on the fixture lake
    make test-warehouse-kills KILL_LAKE=data/lake    the same moments with the live lake's rows

Each test starts the pipeline as a real process, in a scratch database that holds the load before.
The process stops at the moment and says so. A look into pg_stat_activity proves that it is there.
Then SIGKILL, a look at what the kill left, a normal second run, and E1 to E5.

Run as a program, this file is that process: it is the pipeline with hooks that wait.
"""

from __future__ import annotations

import os
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from functools import partial
from pathlib import Path
from typing import Any

import psycopg
import pytest

import warehouse.loader.load as loader
import warehouse.pipeline
from tests.warehouse.builds import SEEDS, build, snapshot
from tests.warehouse.checks import e1_problems, e2_problems, gold_table, rows, table_problems
from tests.warehouse.conftest import scratch_database
from tests.warehouse.lakes import RUNS, lake_at, rewrite_data, set_value
from tests.warehouse.pipelines import (
    REBUILD,
    Result,
    execute,
    pipeline,
    query,
    status,
    without_load_ids,
)
from warehouse.config import WarehouseConfig
from warehouse.dbt_run import PROJECT, ROOT
from warehouse.loader.gold_runs import read_runs, run_by_id
from warehouse.pipeline import STEPS, run_steps

LIVE = os.environ.get("KILL_LAKE")                      # a lake that is only read
OLD_RUN = int(os.environ.get("KILL_OLD_RUN", "15"))     # its gold run for the load before the kill
LATE_BEHIND = 30        # ... at which the late table was this many versions older (see below)
PROJECT_SEEDS = PROJECT / "seeds" if LIVE else SEEDS
ROWS_FIRST = 1500 if LIVE else 3                        # copied before "during the copy"
CONTAINER = "valkyrie-postgres"
KILLED = 128 + signal.SIGKILL


# --- the process that is killed --------------------------------------------------------------
def child(point: str, dbname: str, lake: str, tmp: str, *names: str) -> int:
    """The real pipeline. At `point` it says AT and waits: for SIGKILL, or for a line on stdin."""
    def stop_at(name: str) -> None:
        if name == point:
            print(f"AT {name}", flush=True)
            sys.stdin.readline()

    all_rows, copied = loader.storable_rows, 0

    def rows_with_a_stop(path: Path, source: str) -> Iterator[tuple[Any, ...]]:
        nonlocal copied
        for row in all_rows(path, source):
            copied += 1
            if copied == ROWS_FIRST:
                stop_at("copying")
            yield row

    loader.storable_rows = rows_with_a_stop
    warehouse.pipeline.load = partial(loader.load, after_step=stop_at)  # type: ignore[assignment]
    return run_steps(WarehouseConfig.load().connect_args(dbname), Path(lake), names,
                     say=partial(print, flush=True), project=Path(tmp) / "project",
                     output=Path(tmp), after_step=lambda name: stop_at(f"{name}_done"))


class Victim:
    """One pipeline in its own process."""

    def __init__(self, db: dict[str, Any], lake: Path, tmp: Path, point: str = "none",
                 names: tuple[str, ...] = STEPS) -> None:
        out = tmp / "victim"
        shutil.copytree(PROJECT, out / "project",
                        ignore=shutil.ignore_patterns("target", "logs", "seeds"))
        shutil.copytree(PROJECT_SEEDS, out / "project" / "seeds")
        self.point = point
        self.p = subprocess.Popen(
            [sys.executable, "-m", "tests.warehouse.kill_points", point, db["dbname"], str(lake),
             str(out), *names], cwd=ROOT, text=True, stdin=subprocess.PIPE,
            stdout=subprocess.PIPE)

    def wait_at_point(self) -> None:
        assert self.p.stdout
        seen = []
        for line in self.p.stdout:
            if line.strip() == f"AT {self.point}":
                return
            seen.append(line)
        raise AssertionError(f"{self.point} was never reached: exit {self.p.wait()}, {seen}")

    def dbt(self) -> int:
        """dbt's process id: the only child."""
        out = subprocess.run(["ps", "-o", "pid=", "--ppid", str(self.p.pid)], text=True,
                             capture_output=True, check=True).stdout.split()
        assert len(out) == 1, out
        return int(out[0])

    def kill(self) -> None:
        self.p.kill()
        assert 128 - self.p.wait(10) == KILLED

    def goes_on(self) -> Result:
        """Lets it run to its end: for kills of something else than the process itself."""
        out, _ = self.p.communicate("go\n", timeout=60)
        return Result(self.p.returncode, [x for x in out.splitlines() if " {" in x])


# --- looking and killing ---------------------------------------------------------------------
def until(what: str, check: Callable[[], Any], timeout_s: float = 30) -> Any:
    end = time.monotonic() + timeout_s
    while not (found := check()):
        assert time.monotonic() < end, f"not within {timeout_s} s: {what}"
        time.sleep(0.05)
    return found


def session(db: dict[str, Any], app: str) -> list[dict[str, Any]]:
    return query(db, "select state, wait_event_type, wait_event, query from pg_stat_activity "
                     f"where datname = current_database() and application_name = '{app}'")


def waiting_dbt(db: dict[str, Any], event_type: str, event: str) -> str:
    """Waits until a dbt session waits for this; returns its statement."""
    return str(until(f"dbt waits for {event}", lambda: [
        s["query"] for s in session(db, "dbt")
        if (s["wait_event_type"], s["wait_event"]) == (event_type, event)])[0])


def gone(pid: int) -> bool:
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] == "Z"
    except (FileNotFoundError, ProcessLookupError):
        return True


def kill_postgres() -> None:
    subprocess.run(["docker", "kill", "--signal", "KILL", CONTAINER], check=True,
                   capture_output=True)
    code = subprocess.run(["docker", "wait", CONTAINER], check=True, capture_output=True,
                          text=True).stdout.strip()
    assert code == str(KILLED)


def start_postgres(since: float) -> None:
    subprocess.run(["make", "warehouse-up"], cwd=ROOT, check=True, capture_output=True)
    log = subprocess.run(["docker", "logs", "--since", str(int(since)), CONTAINER], check=True,
                         capture_output=True, text=True)
    assert "automatic recovery in progress" in log.stdout + log.stderr


# --- the state before, and E1 to E5 after ----------------------------------------------------
def lake_of_live_rows(folder: Path, run_id: int | None) -> Path:
    """The live lake as gold run `run_id` left it. Its data files are links, only the small log of
    gold/_runs is a copy, because it is cut here.

    In the live lake no old match ever changed between two gold runs: gold always ran after whole
    matches had arrived. So the old run's cut gets an older version of the late table. Then late
    rows of old matches come with the next load, and dbt has rows to delete."""
    source = Path(LIVE or "").resolve()
    (folder / "gold").mkdir(parents=True)
    for path in source.iterdir():
        if path.name != "gold":
            (folder / path.name).symlink_to(path)
    for path in (source / "gold").iterdir():
        if path.name != "_runs":
            (folder / "gold" / path.name).symlink_to(path)
    shutil.copytree(source / RUNS, folder / RUNS)
    for commit in sorted((folder / RUNS / "_delta_log").glob("*.json"), reverse=True):
        newest = max(r["run_id"] for r in read_runs(folder / RUNS, {"run_id": "long"}))
        if run_id is None or newest <= run_id:
            break
        commit.unlink()
    if run_id is not None:
        version = max(int(f.stem) for f in (folder / RUNS / "_delta_log").glob("*.json"))
        cut = run_by_id(folder / RUNS, run_id)
        rewrite_data(folder, RUNS, version, set_value("late_version",
                                                      cut["late_version"] - LATE_BEHIND))
    return folder


@pytest.fixture(scope="module")
def lake(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The lake of the run that is killed."""
    tmp = tmp_path_factory.mktemp("new")
    return lake_of_live_rows(tmp / "lake", None) if LIVE else lake_at(3, tmp)


@pytest.fixture(scope="module")
def released_before(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Any]]:
    """A database with the load before, built as load 1. On the fixture it is released too; for the
    moved cut of the live rows there is no gold to compare with."""
    tmp = tmp_path_factory.mktemp("old")
    old = lake_of_live_rows(tmp / "lake", OLD_RUN) if LIVE else lake_at(2, tmp)
    with scratch_database() as db:
        r = pipeline(db, old, tmp, *(STEPS[:2] if LIVE else STEPS), seeds=PROJECT_SEEDS)
        assert r.code == 0, r
        yield db


@pytest.fixture
def db(released_before: dict[str, Any]) -> Iterator[dict[str, Any]]:
    with scratch_database(released_before["dbname"]) as args:
        yield args


class State:
    """Everything that a reader can see."""

    def __init__(self, db: dict[str, Any]) -> None:
        self.events = query(db, "select count(*) as n, max(load_id) as newest from raw.events")[0]
        self.loads = query(db, "select * from raw.loads order by load_id")
        self.marts = snapshot(db)
        self.status = status(db)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, State) and vars(self) == vars(other)


def heals(db: dict[str, Any], lake: Path, tmp: Path, first_load: int = 1) -> None:
    """The same command again, and then E1 to E5."""
    r = pipeline(db, lake, tmp / "again", seeds=PROJECT_SEEDS)
    assert (r.code, r.last["status"], r.last["load_id"]) == (0, "released", 2), r
    assert status(db) == (2, True, 2)
    got = snapshot(db)
    with psycopg.connect(**db, autocommit=True, options="-c timezone=UTC") as conn:
        assert e1_problems(conn, lake) == []
        assert e2_problems(conn, first=first_load) == []
        run = run_by_id(lake / RUNS, rows(conn, "select max(gold_run_id) as r from raw.loads"
                                          )[0]["r"])
    for gold, mart, key in (                                                          # E3
            ("match_results", "fct_match", ("match_id",)),
            ("champion_patch_stats", "champion_patch_stats", ("champion_id", "patch_version"))):
        want = gold_table(lake, gold, run[f"{gold}_version"])
        assert want and table_problems(gold, want, got[mart], key) == []
    assert build(db, tmp / "full", "full_", seeds=PROJECT_SEEDS) == {}                # E4
    assert without_load_ids(got) == without_load_ids(snapshot(db, "full_"))
    assert [s for a in ("dbt", "warehouse", "warehouse-loader") for s in session(db, a)] == []
    left = "select * from pg_locks where locktype = 'advisory' and database = " \
           "(select oid from pg_database where datname = current_database())"
    assert query(db, left) == []                                                      # E5
    assert query(db, "select relname from pg_class where relpersistence = 't'") == []
    assert query(db, "select tablename from pg_tables where schemaname = 'marts' "
                     "and tablename like '%\\_\\_dbt\\_%'") == []


# --- K1, K2, K3: the loader ------------------------------------------------------------------
@pytest.mark.parametrize("point", ["silver_copied", "recorded", "committed"])
def test_loader_killed(point: str, db: dict[str, Any], lake: Path, tmp_path: Path) -> None:
    before = State(db)
    victim = Victim(db, lake, tmp_path, point)
    victim.wait_at_point()
    [seen] = session(db, "warehouse")
    assert seen["state"] == ("idle" if point == "committed" else "idle in transaction")
    victim.kill()
    after = State(db)
    if point == "committed":
        assert [x["load_id"] for x in after.loads] == [1, 2]
        assert (after.marts, after.status) == (before.marts, (*before.status[:2], 2))
    else:
        assert after == before
    heals(db, lake, tmp_path)


# --- K6, K7: dbt -----------------------------------------------------------------------------
@pytest.mark.parametrize("killed", ["dbt", "its wrapper"])
def test_dbt_killed_between_the_two_facts(killed: str, db: dict[str, Any], lake: Path,
                                          tmp_path: Path) -> None:
    with psycopg.connect(**db) as holder:              # reading stays possible, writing waits
        holder.execute("lock table marts.fct_player_match in share row exclusive mode")
        victim = Victim(db, lake, tmp_path)
        assert "fct_player_match" in waiting_dbt(db, "Lock", "relation")
        pid = victim.dbt()
        if killed == "dbt":
            os.kill(pid, signal.SIGKILL)
            r = victim.goes_on()
            assert (r.code, r.last["why"]) == (1, "dbt ended with -9"), r
        else:
            victim.kill()
        until("dbt's process is gone", lambda: gone(pid), 5)
        # The lock is still held here: the session ends because its client is gone.
        until("dbt's sessions are gone", lambda: not session(db, "dbt"), 10)
    loads = [query(db, f"select max(built_load_id) as n from marts.{t}")[0]["n"]
             for t in ("fct_match", "fct_player_match")]
    assert (loads, status(db)) == ([2, 1], (2, False, 2))
    heals(db, lake, tmp_path)


@pytest.mark.parametrize("table", ["fct_match", "fct_player_match"])
def test_dbt_killed_between_delete_and_insert(table: str, db: dict[str, Any], lake: Path,
                                              tmp_path: Path) -> None:
    execute(db, "create function public.wait_here() returns trigger language plpgsql as $$ "
                "begin perform pg_advisory_xact_lock(42); return null; end $$")
    execute(db, f"create trigger wait_here before insert on marts.{table} "
                "for each statement execute function public.wait_here()")
    before = snapshot(db)[table]
    deleted = f"select count(*) as n from marts.{table} where xmax <> 0"
    assert query(db, deleted) == [{"n": 0}]
    with psycopg.connect(**db, autocommit=True) as holder:
        holder.execute("select pg_advisory_lock(42)")
        victim = Victim(db, lake, tmp_path)
        assert f'"{table}"' in waiting_dbt(db, "Lock", "advisory")
        assert query(db, deleted)[0]["n"] > 0          # the delete is done, but not committed
        assert snapshot(db)[table] == before           # nobody else sees it
        os.kill(victim.dbt(), signal.SIGKILL)
        r = victim.goes_on()
        assert (r.code, r.last["why"]) == (1, "dbt ended with -9"), r
        until("dbt's sessions are gone", lambda: not session(db, "dbt"), 10)
    assert snapshot(db)[table] == before and status(db) == (2, False, 2)
    execute(db, f"drop trigger wait_here on marts.{table}")
    heals(db, lake, tmp_path)


# --- K9, K10: the wrapper --------------------------------------------------------------------
def test_wrapper_killed_after_the_comparison(db: dict[str, Any], lake: Path, tmp_path: Path
                                             ) -> None:
    victim = Victim(db, lake, tmp_path, "compare_done")
    victim.wait_at_point()
    assert [s["state"] for s in session(db, "warehouse")] == ["idle"]
    victim.kill()
    assert query(db, "select equal from ops.builds order by build_id desc limit 1") == \
        [{"equal": True}]
    assert status(db) == (2, False, 2)
    heals(db, lake, tmp_path)


@pytest.mark.parametrize("point", ["copying", "rebuild_done"])
def test_wrapper_killed_in_a_rebuild(point: str, db: dict[str, Any], lake: Path, tmp_path: Path
                                     ) -> None:
    before = State(db)
    victim = Victim(db, lake, tmp_path, point, REBUILD)
    victim.wait_at_point()
    [seen] = session(db, "warehouse")
    if point == "copying":
        assert seen["query"].startswith("copy raw.events") and seen["state"] == "active"
    victim.kill()
    if point == "copying":                             # the schemas are dropped, not committed
        until("the session is gone", lambda: not session(db, "warehouse"), 10)
        assert State(db) == before
        heals(db, lake, tmp_path)
    else:
        assert query(db, "select load_id from raw.loads") == [{"load_id": 2}]    # ids go on
        assert query(db, "select * from pg_tables where schemaname = 'marts'") == []
        assert status(db) == (*before.status[:2], 2)   # the marts of the old load are noted
        heals(db, lake, tmp_path, first_load=2)


# --- K4, K5, K8: Postgres --------------------------------------------------------------------
@pytest.mark.parametrize("moment", ["copying", "committed", "building"])
def test_postgres_killed(moment: str, db: dict[str, Any], lake: Path, tmp_path: Path) -> None:
    before, t0 = State(db), time.time()
    holder = psycopg.connect(**db)
    try:
        if moment == "building":
            holder.execute("lock table marts.fct_player_match in share row exclusive mode")
            victim = Victim(db, lake, tmp_path)
            assert "fct_player_match" in waiting_dbt(db, "Lock", "relation")
        else:
            victim = Victim(db, lake, tmp_path, moment)
            victim.wait_at_point()
            [seen] = session(db, "warehouse")
            assert (seen["state"], seen["query"].startswith("copy raw.events")) == \
                (("active", True) if moment == "copying" else ("idle", False)), seen
        kill_postgres()
    finally:
        start_postgres(t0)
        holder.close()
    r = victim.goes_on()
    assert r.code == 1 and r.last["status"] == "failed", r
    after = State(db)
    if moment == "copying":
        assert list(r.steps) == ["load"] and after == before
    elif moment == "committed":
        assert list(r.steps) == ["load", "build"] and after.marts == before.marts
        assert [x["load_id"] for x in after.loads] == [1, 2]
    else:
        assert list(r.steps) == ["load", "build"] and after.status == (2, False, 2)
    heals(db, lake, tmp_path)


if __name__ == "__main__":
    sys.exit(child(*sys.argv[1:]))
