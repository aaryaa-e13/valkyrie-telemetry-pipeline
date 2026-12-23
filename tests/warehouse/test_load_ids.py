"""One build reads one load (F1, D6.3b): what a load in the middle of a build must not break."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from tests.warehouse import fixture_rows as fx
from tests.warehouse.builds import SEEDS, build, project_with, row_versions, snapshot
from tests.warehouse.checks import table_problems
from tests.warehouse.conftest import scratch_database
from tests.warehouse.lakes import lake_at
from warehouse.dbt_run import run_dbt
from warehouse.loader.load import run_load

SECOND_FACT = "fct_player_match+"


def problems_at(cut: int, db: dict[str, Any]) -> list[str]:
    got = snapshot(db)
    return (table_problems("fct_match", fx.EXPECTED_MATCHES_AT[cut], got["fct_match"],
                           ("match_id",))
            + table_problems("fct_player_match", fx.expected_players(cut),
                             got["fct_player_match"], ("pick_event_id",)))


@pytest.fixture(scope="module")
def half_built(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Any]]:
    """Load 1 built in full, load 2 only up to the first fact, then load 3 arrives."""
    tmp = tmp_path_factory.mktemp("half")
    with scratch_database() as db:
        assert run_load(db, lake_at(1, tmp))[0] == 0 and build(db, tmp / "dbt") == {}
        assert run_load(db, lake_at(2, tmp))[0] == 0
        assert build(db, tmp / "dbt", args=("build", "--exclude", SECOND_FACT)) == {}
        assert run_load(db, lake_at(3, tmp))[0] == 0
        yield db


@pytest.fixture
def half(half_built: dict[str, Any]) -> Iterator[dict[str, Any]]:
    with scratch_database(half_built["dbname"]) as db:
        yield db


def test_a_load_between_the_two_facts_loses_no_pick(half: dict[str, Any], tmp_path: Path) -> None:
    """Found by the mentor's review: the second fact joined a first fact without load 3's matches,
    but noted load 3 as done. 20 picks of m17 to m23 never came."""
    assert build(half, tmp_path, args=("build", "--select", SECOND_FACT), load=2) == {}
    assert problems_at(2, half) == []                          # load 2, and nothing of load 3
    for _ in range(2):
        assert build(half, tmp_path) == {}
        assert problems_at(3, half) == []


@pytest.mark.parametrize("select, found_by", [
    # the view stg_events still ends at load 2: no pick of load 3 is seen, and a dbt test says so
    ((SECOND_FACT,), ("player_rows_equal_raw_picks", "fail")),
    # the view is new, the first fact is not: the NOT NULL on built_load_id ends the build
    (("stg_events", SECOND_FACT), ("fct_player_match", "error"))])
def test_the_second_fact_alone_for_a_newer_load_is_red_and_loses_nothing(
        half: dict[str, Any], tmp_path: Path, select: tuple[str, ...],
        found_by: tuple[str, str]) -> None:
    bad = build(half, tmp_path, args=("build", "--select", *select), load=3)
    assert found_by in bad.items(), bad
    assert build(half, tmp_path) == {}
    assert problems_at(3, half) == []


def refused(db: dict[str, Any], output: Path, load: int | None, *args: str) -> str:
    r = run_dbt(["build", *args], db, load_id=load, output=output,
                project=project_with(SEEDS, output / "project"))
    assert r.returncode != 0
    return r.stdout + r.stderr


def test_a_build_without_a_load_id_or_for_an_unknown_load_does_nothing(
        half: dict[str, Any], tmp_path: Path) -> None:
    before = snapshot(half)
    assert "load_id" in refused(half, tmp_path, None)
    assert "REFUSED: load 9 is not in raw.loads" in refused(half, tmp_path, 9)
    assert snapshot(half) == before


def test_a_build_for_an_older_load_than_the_tables_hold_is_refused(
        half: dict[str, Any], tmp_path: Path) -> None:
    """Airflow can run an old task again. Here the first fact holds load 2."""
    versions = row_versions(half, "fct_match")
    assert "REFUSED: fct_match holds load 2" in refused(half, tmp_path, 1)
    assert row_versions(half, "fct_match") == versions
    assert build(half, tmp_path, load=2) == {}                 # the same load again is fine
