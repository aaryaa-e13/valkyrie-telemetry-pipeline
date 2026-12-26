"""Released warehouses for the dashboard's tests, in scratch databases (Phase 9).

`fixture_lake`: the warehouse tests' small lake, through the whole real pipeline. Its matches have
two to six players and ids like m01. A player 0 and missing numbers are in it.

`simulated`: the simulator's own matches, ten players each, some of them cheaters, straight into raw
and then through the real dbt models and the real release step, twice. Planted by hand: late and
replayed events, matches without an end, and gaps in the numbering. There is no lake to compare
with, so the comparison is noted by hand, as in Phase 6b's tests."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import psycopg

from tests.warehouse.conftest import scratch_database
from tests.warehouse.lakes import lake_at
from tests.warehouse.measure_flags import one_seed
from tests.warehouse.pipelines import execute, pipeline
from tests.warehouse.random_matches import Row, load_rows
from warehouse.dbt_run import PROJECT
from warehouse.loader.load import prepare_database

SEED, MATCHES, FIRST_LOAD = 7, 240, 150


def fixture_lake(cut: int, db: dict[str, Any], tmp: Path) -> Path:
    lake = lake_at(cut, tmp)
    assert pipeline(db, lake, tmp).code == 0
    return lake


def simulated_rows() -> list[list[Row]]:
    """The events of each match, oldest first, with their planted oddities."""
    rows, _ = one_seed(SEED, MATCHES, 0.05, better=False)
    by_match: dict[str, list[Row]] = {}
    for r in rows:
        by_match.setdefault(r["match_id"], []).append(r)
    out = []
    for i, match in enumerate(by_match.values()):
        kills = [r for r in match if r["event_type"] == "kill"]
        if i % 10 == 3:
            kills[-1]["source"] = "late"
        if i % 17 == 5:
            kills[0]["origin"] = "replay"
        if i % 23 == 7:
            match = [r for r in match if r["event_type"] != "match_end"]              # X1
        if i % 29 == 11:
            match.remove(next(r for r in match if r["event_type"] == "item_purchase"))  # X2
        out.append(match)
    return out


def release_build(db: dict[str, Any], tmp: Path, load: int) -> None:
    seeds = PROJECT / "seeds"
    r = pipeline(db, tmp, tmp, "build", load_id=load, seeds=seeds)
    assert r.code == 0, r
    execute(db, "update ops.builds set compared_at = now(), equal = true "
                f"where load_id = {load} and built_at is not null")
    r = pipeline(db, tmp, tmp, "release", load_id=load, seeds=seeds)
    assert r.code == 0, r


@contextmanager
def simulated(tmp: Path) -> Iterator[dict[str, Any]]:
    matches = simulated_rows()
    with scratch_database() as db:
        for load, part in ((1, matches[:FIRST_LOAD]), (2, matches[FIRST_LOAD:])):
            with psycopg.connect(**db, autocommit=True) as conn:
                prepare_database(conn)
                load_rows(conn, load, [r for m in part for r in m])
                conn.execute("analyze raw.events")
            release_build(db, tmp, load)
        yield db
