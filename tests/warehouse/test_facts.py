"""The two facts and the champion table: equal to the hand-written results and to Spark's gold,
and incremental equals a full build (Phase 6, D6.2)."""

from __future__ import annotations

import contextlib
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import psycopg
import pytest

from tests import gold_corpus as gc
from tests.warehouse import fixture_rows as fx
from tests.warehouse.builds import TABLES, build, row_versions, snapshot
from tests.warehouse.checks import gold_table, table_problems
from tests.warehouse.conftest import scratch_database
from tests.warehouse.lakes import FIXTURE, lake_at
from warehouse.loader.load import run_load

CUTS = (1, 2, 3)
KEYS = {"fct_match": ("match_id",), "fct_player_match": ("pick_event_id",),
        "champion_patch_stats": ("champion_id", "patch_version")}


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Any]]:
    """Three loads. After each: the incremental build, and beside it a full one in new schemas."""
    tmp = tmp_path_factory.mktemp("facts")
    out: dict[str, Any] = {"after": {}, "full": {}, "versions": {}}
    with scratch_database() as db, ThreadPoolExecutor(2) as pool:
        for n in CUTS:
            assert run_load(db, lake_at(n, tmp))[0] == 0
            jobs = [pool.submit(build, db, tmp / "incremental"),
                    pool.submit(build, db, tmp / f"full{n}", f"full{n}_")]
            assert [j.result() for j in jobs] == [{}, {}]
            out["after"][n], out["full"][n] = snapshot(db), snapshot(db, f"full{n}_")
            out["versions"][n] = {t: row_versions(db, t) for t in ("fct_match",
                                                                   "fct_player_match")}
        yield {**out, "db": db}


def columns(rows: list[dict[str, Any]], names: tuple[str, ...]) -> list[dict[str, Any]]:
    return [{c: r[c] for c in names} for r in rows]


@pytest.mark.parametrize("cut", [2, 3])
def test_equal_to_the_hand_written_matches_and_stats(built: dict[str, Any], cut: int) -> None:
    got = built["after"][cut]
    assert table_problems("fct_match", fx.EXPECTED_MATCHES_AT[cut], got["fct_match"],
                          KEYS["fct_match"]) == []
    assert table_problems("champion_patch_stats", fx.EXPECTED_STATS_AT[cut],
                          got["champion_patch_stats"], KEYS["champion_patch_stats"]) == []


@pytest.mark.parametrize("cut", CUTS)
def test_equal_to_sparks_gold_tables(built: dict[str, Any], cut: int) -> None:
    got = built["after"][cut]                                  # gold run n wrote version n - 1
    for mine, golds, names in (("fct_match", "match_results", gc.MATCH_COLUMNS),
                               ("champion_patch_stats", "champion_patch_stats",
                                gc.STAT_COLUMNS)):
        want = gold_table(FIXTURE, golds, cut - 1)
        assert want and set(want[0]) == set(names)
        assert table_problems(mine, want, columns(got[mine], names), KEYS[mine]) == []


@pytest.mark.parametrize("cut", [2, 3])
def test_equal_to_the_hand_written_player_rows(built: dict[str, Any], cut: int) -> None:
    got = built["after"][cut]
    assert table_problems("fct_player_match", fx.expected_players(cut), got["fct_player_match"],
                          KEYS["fct_player_match"]) == []
    left_over = {m["match_id"]: tuple(m[f"{k}_without_player"] for k in (
        "kills", "deaths", "purchases", "gold")) for m in got["fct_match"]}
    assert left_over == {m: fx.WITHOUT_PLAYER.get(m, (0, 0, 0, 0)) for m in left_over}


@pytest.mark.parametrize("cut", CUTS)
def test_e4_incremental_equals_a_full_build(built: dict[str, Any], cut: int) -> None:
    for table in TABLES:
        assert built["after"][cut][table] == built["full"][cut][table], table
    # Nobody has three scored matches here; test_player_flags.py does this with rows.
    assert [t for t in TABLES if not built["after"][cut][t]] == ["player_flags"]


@pytest.mark.parametrize("cut", [2, 3])
def test_only_the_touched_matches_are_written_again(built: dict[str, Any], cut: int) -> None:
    for table in ("fct_match", "fct_player_match"):
        before, after = built["versions"][cut - 1][table], built["versions"][cut][table]
        assert {m for m in after if after[m] != before.get(m)} == fx.TOUCHED[cut], table


# --- planted faults: exactly the named check turns red --------------------------------------

def sql(statement: str) -> Callable[[dict[str, Any]], None]:
    def run(db: dict[str, Any]) -> None:
        with psycopg.connect(**db, autocommit=True) as conn:
            assert conn.execute(statement).rowcount == 1           # type: ignore[arg-type]
    return run


FAULTS = {
    "match_events_equal_raw": sql(            # an old match, an old load id, a new event
        "insert into raw.events select (jsonb_populate_record(e, "
        "'{\"event_id\": \"planted\"}')).* from raw.events as e where event_id = 'm01-4'"),
    "player_rows_equal_raw_picks": sql(
        "delete from marts.fct_player_match where pick_event_id = 'm01-2'"),
    "player_sums_equal_match": sql(
        "update marts.fct_player_match set kills = kills + 1 where pick_event_id = 'm17-2'"),
    "a match's gold, though every price is there": sql(
        "update marts.fct_match set gold_spent = null where match_id = 'm17'"),
    "nothing in dbt, only E4": sql(
        "update marts.fct_match set duration_s = 1 where match_id = 'm01'")}


@pytest.fixture(scope="module")
def planted(built: dict[str, Any], tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Each fault in its own copy of the finished database, then `dbt build` as usual. The copies
    are made one by one (Postgres wants that), the builds run side by side."""
    tmp = tmp_path_factory.mktemp("faults")
    with contextlib.ExitStack() as stack, ThreadPoolExecutor(len(FAULTS)) as pool:
        copies = {name: stack.enter_context(scratch_database(built["db"]["dbname"]))
                  for name in FAULTS}
        for name, plant in FAULTS.items():
            plant(copies[name])
        jobs = {name: pool.submit(build, db, tmp / str(i))
                for i, (name, db) in enumerate(copies.items())}
        return {name: (job.result(), snapshot(copies[name])) for name, job in jobs.items()}


@pytest.mark.parametrize("check", list(FAULTS)[:3])
def test_exactly_the_named_check_finds_the_planted_fault(planted: dict[str, Any], check: str
                                                         ) -> None:
    failed = {k: v for k, v in planted[check][0].items() if v != "skipped"}
    assert failed == {check: "fail"}


def test_gold_that_is_not_known_without_a_reason_is_found(planted: dict[str, Any]) -> None:
    [found] = [f for name, (f, _) in planted.items() if name.startswith("a match's gold")]
    assert {k: v for k, v in found.items() if v != "skipped"} == {"player_sums_equal_match": "fail"}


def test_e4_finds_a_changed_number_in_a_match_that_no_load_touches(
        planted: dict[str, Any], built: dict[str, Any]) -> None:
    bad, after = planted["nothing in dbt, only E4"]
    assert bad == {}                                           # dbt's own tests do not see it
    problems = table_problems("fct_match", built["full"][3]["fct_match"], after["fct_match"],
                              KEYS["fct_match"])
    assert problems == ["fct_match: ('m01',) duration_s: expected 600, found 1"]
