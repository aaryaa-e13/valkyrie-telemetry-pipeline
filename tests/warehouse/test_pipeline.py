"""`make warehouse`: load, build, compare, release, and each step alone (D6.4)."""

from __future__ import annotations

import json
import shutil
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import psycopg
import pytest

import warehouse.loader.load as loader
from common.delta_log import live_adds, read_commits
from tests.warehouse import fixture_rows as fx
from tests.warehouse.builds import SEEDS, TABLES, build, snapshot
from tests.warehouse.checks import e1_problems, e2_problems, table_problems
from tests.warehouse.conftest import scratch_database
from tests.warehouse.lakes import lake_at
from tests.warehouse.pipelines import (
    OUR_ADVISORY_LOCKS,
    REBUILD,
    execute,
    later_gold_run,
    pipeline,
    query,
    status,
    without_load_ids,
)
from tests.warehouse.test_loader_refusals import LATE, SILVER, another_id
from warehouse.pipeline import PIPELINE_LOCK, Run


@pytest.fixture(scope="module")
def base(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Any]]:
    """Cut 2, released as load 1."""
    tmp = tmp_path_factory.mktemp("base")
    with scratch_database() as db:
        assert pipeline(db, lake_at(2, tmp), tmp).code == 0
        yield db


@pytest.fixture(scope="module")
def newer(base: dict[str, Any], tmp_path_factory: pytest.TempPathFactory
          ) -> Iterator[dict[str, Any]]:
    """Then cut 3, released as load 2: every dbt table was replaced once."""
    tmp = tmp_path_factory.mktemp("newer")
    with scratch_database(base["dbname"]) as db:
        assert pipeline(db, lake_at(3, tmp), tmp).code == 0
        yield db


@pytest.fixture
def at2(base: dict[str, Any]) -> Iterator[dict[str, Any]]:
    with scratch_database(base["dbname"]) as db:
        yield db


@pytest.fixture
def at3(newer: dict[str, Any]) -> Iterator[dict[str, Any]]:
    with scratch_database(newer["dbname"]) as db:
        yield db


def test_two_runs_end_released_and_equal_to_the_hand_written_tables(newer: dict[str, Any],
                                                                    tmp_path: Path) -> None:
    assert status(newer) == (2, True, 2)
    got = snapshot(newer)
    assert table_problems("m", fx.EXPECTED_MATCHES_AT[3], got["fct_match"], ("match_id",)) == []
    releases = query(newer, "select * from ops.releases order by build_id")
    assert [(r["load_id"], r["gold_run_id"], r["silver_version"], r["matches"],
             r["champion_rows"]) for r in releases] == [(1, 2, 4, 15, 8), (2, 3, 6, 22, 13)]
    assert query(newer, OUR_ADVISORY_LOCKS) == []


def test_nothing_new_to_load_still_builds_so_a_changed_seed_arrives(at2: dict[str, Any],
                                                                    tmp_path: Path) -> None:
    """And a killed build heals: here half of the second fact is gone."""
    execute(at2, "delete from marts.fct_player_match where match_id < 'm05'")
    seeds = tmp_path / "seeds"
    shutil.copytree(SEEDS, seeds)
    changes = seeds / "champion_changes.csv"
    changes.write_text(changes.read_text().replace("ch_b,14.4,", "ch_b,14.3,"))
    execute(at2, "update marts.fct_match set built_load_id = 0")   # as after a kill before it
    execute(at2, "update marts.fct_player_match set built_load_id = 0")
    r = pipeline(at2, lake_at(2, tmp_path), tmp_path, seeds=seeds)
    assert (r.code, r.steps["load"]["status"], r.last["status"]) == (0, "up_to_date", "released")
    keys = {p["pick_event_id"]: p["champion_key"] for p in snapshot(at2)["fct_player_match"]}
    assert keys["m01-3"] == "ch_b@14.3"
    assert status(at2) == (1, True, 1)


def test_gold_runs_again_during_the_build(at2: dict[str, Any], tmp_path: Path) -> None:
    lake = lake_at(2, tmp_path)

    def meanwhile(step: str) -> None:
        if step == "load":
            later_gold_run(lake)

    r = pipeline(at2, lake, tmp_path, after_step=meanwhile)
    assert r.code == 0 and r.steps["compare"]["status"] == "equal", r
    assert r.last["gold_run_id"] == 2                          # the load's run, not the newest


# --- the compare step, on planted faults ----------------------------------------------------
FAULTS = {
    "one win more": ("update marts.champion_patch_stats set wins = wins + 1 "
                     "where champion_id = 'ch_a' and patch_version = '14.3'", "wins"),
    "one match less": ("delete from marts.fct_match where match_id = 'm01'", "only in gold"),
    "one match more": ("insert into marts.fct_match select (jsonb_populate_record(m, "
                       "'{\"match_id\": \"m99\"}')).* from marts.fct_match as m "
                       "where match_id = 'm01'", "only in the marts"),
    "two flags swapped": ("update marts.fct_match set flags = array(select f from unnest(flags) "
                          "with ordinality as x (f, i) order by i desc) "
                          "where match_id = 'm17'", "flags")}


@pytest.mark.parametrize("fault", FAULTS)
def test_a_difference_to_gold_is_found_and_never_released(fault: str, at3: dict[str, Any],
                                                          tmp_path: Path) -> None:
    statement, shown = FAULTS[fault]
    lake = lake_at(3, tmp_path)
    assert pipeline(at3, lake, tmp_path, "compare", load_id=2).code == 0
    assert execute(at3, statement) == 1
    r = pipeline(at3, lake, tmp_path, "compare", "release", load_id=2)
    assert (r.code, list(r.steps), r.last["status"]) == (1, ["compare"], "failed")
    assert r.last["differences"] == 1 and shown in r.last["first"][0], r.last
    alone = pipeline(at3, lake, tmp_path, "release", load_id=2)
    assert alone.code == 2 and "compare it first" in alone.last["why"]


def test_nothing_compared_is_never_equal(at2: dict[str, Any], tmp_path: Path) -> None:
    """Gold's tables and the marts are both empty: no difference, and still a failure."""
    lake = lake_at(2, tmp_path)
    for name in ("match_results", "champion_patch_stats"):
        for f in (lake / "gold" / name / "_delta_log").glob("*.json"):
            acts = [json.loads(x) for x in f.read_text().splitlines()]
            f.write_text("".join(json.dumps(a) + "\n" for a in acts if "add" not in a))
        execute(at2, f"truncate marts.{'fct_match' if 'match_r' in name else name}")
    r = pipeline(at2, lake, tmp_path, "compare", load_id=1)
    assert (r.code, r.last["status"]) == (1, "failed")
    assert all("nothing was compared" in x for x in r.last["first"]) and r.last["differences"] == 2


def test_a_file_of_golds_old_version_is_gone(at2: dict[str, Any], tmp_path: Path) -> None:
    lake = lake_at(2, tmp_path)
    table = lake / "gold/match_results"
    add = live_adds([c for c in read_commits(table) if c[0] <= 1])[0]
    (table / unquote(add["path"])).unlink()
    r = pipeline(at2, lake, tmp_path, "compare", load_id=1)
    assert (r.code, r.last["status"]) == (2, "refused") and "is gone" in r.last["why"]


# --- the steps alone, in a wrong order, or for an old load ----------------------------------
def test_an_old_task_run_again_is_refused_and_changes_nothing(at3: dict[str, Any],
                                                              tmp_path: Path) -> None:
    before, lake = snapshot(at3), lake_at(3, tmp_path)
    for name in ("build", "compare", "release"):
        r = pipeline(at3, lake, tmp_path, name, load_id=1)
        assert (r.code, r.last["status"]) == (2, "refused"), r
    assert "older" in pipeline(at3, lake, tmp_path, "build", load_id=1).last["why"]
    r = pipeline(at3, lake, tmp_path, "build", load_id=9)
    assert r.code == 2 and "no load 9" in r.last["why"]
    assert snapshot(at3) == before and status(at3) == (2, True, 2)


def test_each_step_alone_can_run_twice(at3: dict[str, Any], tmp_path: Path) -> None:
    lake = lake_at(3, tmp_path)
    for name in ("load", "compare", "compare", "release", "release"):
        r = pipeline(at3, lake, tmp_path, name, load_id=2)
        assert r.code == 0 and r.last["load_id"] == 2, r
    assert len(query(at3, "select * from ops.releases")) == 2


def test_an_event_that_the_incremental_step_cannot_see_ends_the_build(at2: dict[str, Any],
                                                                      tmp_path: Path) -> None:
    execute(at2, "insert into raw.events select (jsonb_populate_record(e, '{\"event_id\": "
                 "\"planted\"}')).* from raw.events as e where event_id = 'm01-4'")
    lake = lake_at(2, tmp_path)
    r = pipeline(at2, lake, tmp_path)
    assert (r.code, r.last["status"]) == (1, "failed")
    assert r.last["failed"] == ["match_events_equal_raw: fail"]
    assert status(at2) == (1, False, 1)                        # not released any more
    for name in ("compare", "release"):
        r = pipeline(at2, lake, tmp_path, name, load_id=1)
        assert r.code == 2 and "build it again" in r.last["why"]


def test_one_run_at_a_time_and_never_next_to_a_killed_runs_dbt(at2: dict[str, Any],
                                                               tmp_path: Path) -> None:
    lake = lake_at(2, tmp_path)
    with psycopg.connect(**at2, autocommit=True) as other:
        other.execute("select pg_advisory_lock(%s)", (PIPELINE_LOCK,))
        r = pipeline(at2, lake, tmp_path, "load")
        assert (r.code, r.last["status"]) == (1, "busy")
        assert "another warehouse run" in r.last["why"]
    with psycopg.connect(**at2, application_name="dbt"):
        r = pipeline(at2, lake, tmp_path, "load", wait_s=0.5)
        assert (r.code, r.last["status"]) == (1, "busy") and "killed run" in r.last["why"]
    assert pipeline(at2, lake, tmp_path, "load").code == 0


# --- a reader who leaves a transaction open ----------------------------------------------------
def test_a_reader_of_the_status_never_stops_a_run(at2: dict[str, Any], tmp_path: Path) -> None:
    """`create or replace view` waits for every open reader, so the SQL files run only if needed.
    A copied database needs them once, so that comes first."""
    with psycopg.connect(**at2, autocommit=True) as conn:
        assert loader.prepare_database(conn)
    with psycopg.connect(**at2) as reader:
        reader.execute("select * from ops.status")
        r = pipeline(at2, lake_at(2, tmp_path), tmp_path, lock_timeout_s=1)
        assert (r.code, r.last["status"]) == (0, "released"), r


@pytest.mark.parametrize("names, stopped", [((), "build"), (REBUILD, "rebuild")])
def test_a_reader_of_a_mart_ends_the_run_with_advice(names: tuple[str, ...], stopped: str,
                                                     at2: dict[str, Any], tmp_path: Path) -> None:
    """The run gives up instead of waiting for ever, with every other reader queued behind it.
    The scratch database's own limit is off, or it would hide that ours is missing."""
    execute(at2, f"alter database {at2['dbname']} set lock_timeout = 0")
    lake = lake_at(2, tmp_path)
    with psycopg.connect(**at2, application_name="a forgotten window") as reader:
        reader.execute("select * from marts.dim_patch")
        r = pipeline(at2, lake, tmp_path, *names, lock_timeout_s=1)
        assert (r.code, list(r.steps)[-1], r.last["status"]) == (1, stopped, "failed"), r
        assert "transaction open" in r.last["why"] and "run the same command again" in r.last["why"]
        who = [x["application_name"] for x in r.last["open_transactions"]]
        assert who == ["a forgotten window"]
    r = pipeline(at2, lake, tmp_path)
    assert (r.code, r.last["status"]) == (0, "released"), r


def test_the_advice_names_only_sessions_that_somebody_can_close(at2: dict[str, Any]) -> None:
    """Postgres' own processes have transactions too: autovacuum was named once, without a user
    or a name. Here it is the helper of a parallel query, because that one comes when called."""
    app = "a forgotten window"
    helper = "-c max_parallel_workers_per_gather=1 -c debug_parallel_query=on"
    with (ThreadPoolExecutor(1) as pool, psycopg.connect(**at2, autocommit=True) as conn,
          psycopg.connect(**at2, autocommit=True, application_name=app, options=helper) as reader):
        reading = pool.submit(reader.execute, "select pg_sleep(30) from marts.dim_patch limit 1")
        until, seen = time.monotonic() + 10, 0
        while seen != 2 and time.monotonic() < until:
            seen = len(conn.execute("select from pg_stat_activity where datname = "
                                    "current_database() and application_name = %s "
                                    "and xact_start is not null", (app,)).fetchall())
        named = Run(conn, at2, Path()).blocked().more["open_transactions"]
        reader.cancel()
        with pytest.raises(psycopg.errors.QueryCanceled):
            reading.result()
    assert (seen, [x["application_name"] for x in named]) == (2, [app])


def test_the_sql_files_run_again_if_one_changed_or_a_schema_is_gone(
        at2: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    files = tmp_path / "sql"
    shutil.copytree(loader.SQL_FOLDER, files)
    monkeypatch.setattr(loader, "SQL_FOLDER", files)
    (files / "003_new.sql").write_text("create table if not exists ops.new (n int);")
    with psycopg.connect(**at2, autocommit=True) as conn:
        assert [loader.prepare_database(conn) for _ in range(2)] == [True, False]
        conn.execute("drop schema marts cascade")
        assert [loader.prepare_database(conn) for _ in range(2)] == [True, False]
    assert query(at2, "select to_regclass('ops.new') is not null as made") == [{"made": True}]


def test_postgres_does_not_answer(at2: dict[str, Any], tmp_path: Path) -> None:
    r = pipeline({**at2, "port": 1}, tmp_path, tmp_path)
    assert (r.code, list(r.steps), r.last["status"]) == (1, ["load"], "failed")


# --- rebuild --------------------------------------------------------------------------------
def test_a_rebuild_after_a_new_lake_with_a_kill_before_its_build(at3: dict[str, Any],
                                                                 tmp_path: Path) -> None:
    """The lake was made again and has fewer matches. The load is refused, the rebuild reloads,
    and is killed before dbt starts (K10). Then a normal run must heal it."""
    execute(at3, "create schema mine")
    execute(at3, "create table mine.notes as select 1 as n")
    execute(at3, "create table public.notes as select 2 as n")
    lake = lake_at(2, tmp_path)
    another_id(lake, SILVER)
    another_id(lake, LATE)
    assert pipeline(at3, lake, tmp_path).code == 2
    assert status(at3) == (2, True, 2)                         # still the old state, released

    r = pipeline(at3, lake, tmp_path, "rebuild")               # and nothing after it
    assert (r.code, r.last["status"], r.last["load_id"]) == (0, "reloaded", 3)   # ids go on
    assert status(at3) == (3, False, 3)                        # the marts are empty: not released
    assert query(at3, "select * from pg_tables where schemaname = 'marts'") == []

    r = pipeline(at3, lake, tmp_path)
    assert (r.code, r.steps["load"]["status"], r.last["load_id"]) == (0, "up_to_date", 3), r
    got = snapshot(at3)
    assert table_problems("m", fx.EXPECTED_MATCHES_AT[2], got["fct_match"], ("match_id",)) == []
    assert build(at3, tmp_path / "full", "full_") == {}
    assert got == snapshot(at3, "full_")
    with psycopg.connect(**at3, autocommit=True, options="-c timezone=UTC") as conn:
        assert e1_problems(conn, lake) == []
        assert e2_problems(conn, first=3) == []
    assert query(at3, "select n from mine.notes union all select n from public.notes "
                      "order by n") == [{"n": 1}, {"n": 2}]


def test_a_rebuild_gives_the_same_tables(at3: dict[str, Any], tmp_path: Path) -> None:
    before = without_load_ids(snapshot(at3))
    r = pipeline(at3, lake_at(3, tmp_path), tmp_path, *REBUILD)
    assert (r.code, r.last["status"], r.last["load_id"]) == (0, "released", 3), r
    assert without_load_ids(snapshot(at3)) == before


def test_a_rebuild_that_is_refused_leaves_everything(at3: dict[str, Any], tmp_path: Path) -> None:
    before = snapshot(at3)
    r = pipeline(at3, tmp_path / "no lake", tmp_path, *REBUILD)
    assert (r.code, list(r.steps)) == (2, ["rebuild"])
    assert snapshot(at3) == before and status(at3) == (2, True, 2)


# --- the reader role, after the second build --------------------------------------------------
def as_reader(db: dict[str, Any], statement: str) -> str:
    with psycopg.connect(**db, autocommit=True) as conn:
        conn.execute("set role reader")
        try:
            conn.execute(statement)                                # type: ignore[arg-type]
        except psycopg.errors.InsufficientPrivilege:
            return "denied"
        return "allowed"


def test_the_reader_reads_marts_and_ops_after_the_second_build(newer: dict[str, Any]) -> None:
    names = [f"marts.{t}" for t in TABLES] + ["ops.status", "ops.releases", "ops.builds",
                                              "ops.flag_changes", "ops.released_flags"]
    assert "marts.player_flags" in names
    assert {n: as_reader(newer, f"select * from {n}") for n in names} == dict.fromkeys(
        names, "allowed")


def test_the_reader_reads_no_events_and_writes_nowhere(newer: dict[str, Any]) -> None:
    statements = [
        *(f"select * from {t}" for t in ("raw.events", "raw.loads", "staging.stg_events",
                                         "staging.patches")),
        *(f"create table {s}.x (n int)" for s in ("raw", "staging", "marts", "ops", "public")),
        "create temporary table x (n int)", "create schema x",
        "insert into marts.dim_patch values ('1.1', null, null)",
        "update marts.fct_match set n_events = 0", "delete from ops.releases",
        "update marts.player_flags set flagged = false", "delete from ops.flag_changes",
        "insert into ops.released_flags values ('p', 1, 1, true, 1)",
        "truncate marts.fct_match", "drop table marts.dim_patch"]
    assert {s: as_reader(newer, s) for s in statements} == dict.fromkeys(statements, "denied")

