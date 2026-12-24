"""Champions by patch (SCD2), the other dimensions, and the facts' keys into them (D6.3).

The test seeds: 14.2 is out on 2026-10-01, 14.3 on 2026-11-01, 14.4 at t(10, 0). Champion a changes
in 14.3 and 14.4, c only in 14.3, b and f only in 14.4, d and e never."""

from __future__ import annotations

import contextlib
import shutil
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg
import pytest

from tests.warehouse import fixture_rows as fx
from tests.warehouse.builds import SEEDS, build, row_versions, snapshot
from tests.warehouse.checks import rows, table_problems
from tests.warehouse.conftest import scratch_database
from tests.warehouse.lakes import lake_at
from warehouse.dbt_run import PROJECT
from warehouse.loader.load import run_load

OCT_1, NOV_1 = datetime(2026, 10, 1, tzinfo=UTC), datetime(2026, 11, 1, tzinfo=UTC)
T = fx.RELEASE_14_4

# --- written by hand from the two seed files ------------------------------------------------
VERSIONS = [
    ("ch_a@14.2", "tank", 10, OCT_1, NOV_1), ("ch_a@14.3", "tank", 11, NOV_1, T),
    ("ch_a@14.4", "mage", 12, T, None),
    ("ch_b@14.2", "mage", 20, OCT_1, T), ("ch_b@14.4", "mage", 21, T, None),
    ("ch_c@14.2", "mage", 30, OCT_1, NOV_1), ("ch_c@14.3", "mage", 31, NOV_1, None),
    ("ch_d@14.2", "tank", 40, OCT_1, None), ("ch_e@14.2", "mage", 50, OCT_1, None),
    ("ch_f@14.2", "tank", 60, OCT_1, T), ("ch_f@14.4", "tank", 61, T, None),
    ("unknown", None, None, None, None)]
# Every champion and patch that the fixture's picks bring together.
KEY = {("ch_a", "14.2"): "ch_a@14.2", ("ch_a", "14.3"): "ch_a@14.3",
       ("ch_a", "14.4"): "ch_a@14.4", ("ch_a", "15.9"): "unknown",
       ("ch_b", "14.2"): "ch_b@14.2", ("ch_b", "14.3"): "ch_b@14.2",
       ("ch_b", "14.4"): "ch_b@14.4", ("ch_c", "14.3"): "ch_c@14.3",
       ("ch_d", "14.3"): "ch_d@14.2", ("ch_e", "14.3"): "ch_e@14.2", ("ch_e", None): "unknown",
       ("ch_f", "14.3"): "ch_f@14.2", ("ch_zz", "14.3"): "unknown", ("ch_zz", "15.9"): "unknown"}
# pick -> (its version, the version that a join by the time of the pick would give)
BY_PATCH_NOT_BY_TIME = {
    "m20-3": ("ch_b@14.2", "ch_b@14.4"),       # B: the match runs across the release
    "m13-2": ("ch_f@14.2", "ch_f@14.4"),       # D: 14.3 played after the release of 14.4
    "m17-2": ("ch_a@14.3", "ch_a@14.4"), "m17-4": ("ch_b@14.2", "ch_b@14.4")}
SAME_BOTH_WAYS = {"m20-2": "ch_a@14.3",        # B: picked 3 s before the release
                  "m10-2": "ch_a@14.4", "m21-2": "ch_a@14.2"}     # A: an old patch, all late


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Any]]:
    tmp = tmp_path_factory.mktemp("dimensions")
    with scratch_database() as db:
        assert run_load(db, lake_at(3, tmp))[0] == 0
        assert build(db, tmp / "dbt") == {}
        yield {"db": db, "tables": snapshot(db)}


def test_the_champion_versions_equal_the_hand_written_ones(warehouse: dict[str, Any]) -> None:
    want = [{"champion_key": k, "champion_id": k.split("@")[0], "role": role, "power": power,
             "first_patch": k.split("@")[1] if "@" in k else None, "valid_from": start,
             "valid_to": end} for k, role, power, start, end in VERSIONS]
    assert table_problems("dim_champion", want, warehouse["tables"]["dim_champion"],
                          ("champion_key",)) == []


def test_every_pick_has_the_version_of_its_own_patch(warehouse: dict[str, Any]) -> None:
    picks = [x for x in fx.ROWS_AT[3] if x["event_type"] == "champion_pick"]
    want = [{"pick_event_id": x["event_id"],
             "champion_key": KEY[x["champion_id"], x["patch_version"]],
             "patch_key": x["patch_version"] if x["patch_version"] in ("14.2", "14.3", "14.4")
             else "unknown"} for x in picks]
    assert {(x["champion_id"], x["patch_version"]) for x in picks} == set(KEY)
    assert table_problems("fct_player_match", want, warehouse["tables"]["fct_player_match"],
                          ("pick_event_id",)) == []


def test_the_join_is_by_patch_and_not_by_time(warehouse: dict[str, Any]) -> None:
    keys = {r["pick_event_id"]: r["champion_key"]
            for r in warehouse["tables"]["fct_player_match"]}
    with psycopg.connect(**warehouse["db"]) as conn:
        by_time = {r["pick_event_id"]: r["champion_key"] for r in rows(conn, """
            select p.pick_event_id, c.champion_key
            from marts.fct_player_match as p
            join marts.dim_champion as c on p.champion_id = c.champion_id
                and p.picked_at >= c.valid_from
                and (p.picked_at < c.valid_to or c.valid_to is null)""")}
    for pick, (patch_version, time_version) in BY_PATCH_NOT_BY_TIME.items():
        assert (keys[pick], by_time[pick]) == (patch_version, time_version), pick
    for pick, version in SAME_BOTH_WAYS.items():
        assert (keys[pick], by_time[pick]) == (version, version), pick


def test_the_patches_and_the_matches_keys_into_them(warehouse: dict[str, Any]) -> None:
    got = warehouse["tables"]
    assert [tuple(r.values()) for r in got["dim_patch"]] == [
        ("14.2", OCT_1, NOV_1), ("14.3", NOV_1, T), ("14.4", T, None), ("unknown", None, None)]
    keys = {r["match_id"]: r["patch_key"] for r in got["fct_match"]}
    assert keys == {m["match_id"]: m["patch_version"]
                    if m["patch_version"] in ("14.2", "14.3", "14.4") else "unknown"
                    for m in fx.EXPECTED_MATCHES_AT[3]}
    assert (keys["m16"], keys["m22"]) == ("unknown", "unknown")    # two patches; 15.9


def test_one_row_per_player_id(warehouse: dict[str, Any]) -> None:
    got = {r["player_id"]: r for r in warehouse["tables"]["dim_player"]}
    picks = [x for x in fx.ROWS_AT[3] if x["event_type"] == "champion_pick"]
    assert set(got) == {x["player_id"] for x in picks}
    assert [k for k, r in got.items() if r["is_placeholder"]] == ["0"]
    assert (got["0"]["n_matches"], got["p_190009"]["n_matches"]) == (2, 1)
    assert (got["0"]["first_pick_at"], got["0"]["last_pick_at"]) == (fx.t(8, 2), fx.t(18, 4))


# --- planted faults, then dbt's tests: exactly the named check turns red --------------------
# Champion f changes in 14.4, and nobody picked it there: only its own dates are wrong.
FAULTS = {
    "champion_versions_no_overlap": "update marts.dim_champion set valid_to = valid_to "
                                    "+ interval '1 day' where champion_key = 'ch_f@14.2'",
    "champion_versions_no_gap": "update marts.dim_champion set valid_to = valid_to "
                                "- interval '1 day' where champion_key = 'ch_f@14.2'",
    "one_champion_row_per_pick": "insert into marts.dim_champion select 'ch_e@14.3', champion_id, "
                                 "'14.3', role, power, note, timestamptz '2026-11-01 00:00+00', "
                                 "null from marts.dim_champion where champion_key = 'ch_e@14.2'",
    "changes_name_known_patches": "insert into staging.champion_changes "
                                  "values ('ch_d', '14.9', 'tank', 41, 'a patch with no date')",
    "facts_have_their_dimension_rows": "delete from marts.dim_player where player_id = 'p_010002'"}
# What a join by time would write for m13's pick.
JOINED_BY_TIME = ("update marts.fct_player_match set champion_key = 'ch_f@14.4' "
                  "where pick_event_id = 'm13-2'")


@pytest.fixture(scope="module")
def red(warehouse: dict[str, Any], tmp_path_factory: pytest.TempPathFactory
        ) -> dict[str, dict[str, str]]:
    """`dbt test` on a copy of the finished database for each fault, side by side."""
    tmp = tmp_path_factory.mktemp("faults")
    plants = {**FAULTS, "joined by time": JOINED_BY_TIME}
    with contextlib.ExitStack() as stack, ThreadPoolExecutor(6) as pool:
        jobs = {}
        for i, (name, statement) in enumerate(plants.items()):
            db = stack.enter_context(scratch_database(warehouse["db"]["dbname"]))
            with psycopg.connect(**db, autocommit=True) as conn:
                assert conn.execute(statement).rowcount == 1       # type: ignore[arg-type]
            jobs[name] = (db, tmp / str(i))
        done = {n: pool.submit(build, db, out, args=("test",)) for n, (db, out) in jobs.items()}
        return {n: job.result() for n, job in done.items()}


@pytest.mark.parametrize("check", list(FAULTS))
def test_exactly_the_named_check_finds_the_planted_fault(red: dict[str, dict[str, str]],
                                                         check: str) -> None:
    assert red[check] == {check: "fail"}


def test_a_pick_joined_by_time_is_found(red: dict[str, dict[str, str]]) -> None:
    assert red["joined by time"] == {"one_champion_row_per_pick": "fail"}


# --- other seeds on the finished warehouse --------------------------------------------------

def test_a_corrected_seed_reaches_old_rows_without_a_new_load(warehouse: dict[str, Any],
                                                              tmp_path: Path) -> None:
    """b changed in 14.3 and not in 14.4, and 15.9 gets a date. No load brings these matches."""
    seeds = tmp_path / "seeds"
    shutil.copytree(SEEDS, seeds)
    changes = seeds / "champion_changes.csv"
    text = changes.read_text(encoding="utf-8")
    assert text.count("ch_b,14.4,") == 1
    changes.write_text(text.replace("ch_b,14.4,", "ch_b,14.3,"), encoding="utf-8")
    with (seeds / "patches.csv").open("a", encoding="utf-8") as f:
        f.write("15.9,2026-12-10T00:00:00Z\n")

    with scratch_database(warehouse["db"]["dbname"]) as db:
        before = {t: row_versions(db, t) for t in ("fct_match", "fct_player_match")}
        with ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(build, db, tmp_path / "again", seeds=seeds),
                    pool.submit(build, db, tmp_path / "full", "full_", seeds=seeds)]
            assert [j.result() for j in jobs] == [{}, {}]
        assert "15.9," in (seeds / "patches.csv").read_text(encoding="utf-8")   # still a seed
        after = {t: row_versions(db, t) for t in before}
        got = snapshot(db)
        assert got == snapshot(db, "full_")
    keys = {r["pick_event_id"]: r["champion_key"] for r in got["fct_player_match"]}
    assert (keys["m01-3"], keys["m21-3"], keys["m16-3"]) == ("ch_b@14.3", "ch_b@14.2", "ch_b@14.3")
    assert (keys["m22-3"], keys["m22-2"]) == ("ch_a@14.4", "unknown")
    b_moved = {x["match_id"] for x in fx.ROWS_AT[3] if x["event_type"] == "champion_pick"
               and x["champion_id"] == "ch_b" and x["patch_version"] in ("14.3", "14.4")}
    written = {t: {m for m in after[t] if after[t][m] != before[t][m]} for t in before}
    assert written == {"fct_match": {"m22"}, "fct_player_match": b_moved | {"m22"}}


def test_no_fact_row_is_dropped_if_no_seed_knows_the_champion(warehouse: dict[str, Any],
                                                              tmp_path: Path) -> None:
    """The project's own seeds hold the simulator's champions, and none of the fixture's."""
    with scratch_database(warehouse["db"]["dbname"]) as db:
        assert build(db, tmp_path / "own", seeds=PROJECT / "seeds") == {}
        got = snapshot(db)
    old = warehouse["tables"]
    assert {r["champion_key"] for r in got["fct_player_match"]} == {"unknown"}
    assert len(got["fct_player_match"]) == len(old["fct_player_match"])
    assert got["champion_patch_stats"] == old["champion_patch_stats"]
    assert len(got["dim_champion"]) == 32 + 1
