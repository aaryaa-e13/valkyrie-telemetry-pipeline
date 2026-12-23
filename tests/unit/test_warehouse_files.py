"""Which files a load takes, on the fixture lake (Phase 6, D6.1). No Postgres needed."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from common.delta_log import read_commits
from warehouse.loader.delta_files import files_to_load, list_files
from warehouse.loader.errors import Refused
from warehouse.loader.gold_runs import newest_run
from warehouse.loader.load import COLUMNS
from warehouse.loader.parquet_rows import read_rows

LAKE = Path(__file__).resolve().parents[1] / "fixtures" / "warehouse_lake"
SILVER = LAKE / "silver/game_events"
OPTIMIZE = 5                                  # silver's version, between cut 2 (4) and cut 3 (6)


def test_the_fixture_has_one_optimize_between_cut_2_and_cut_3() -> None:
    ops = {v: a["commitInfo"]["operation"] for v, acts in read_commits(SILVER) for a in acts
           if "commitInfo" in a}
    assert [v for v, op in ops.items() if op == "OPTIMIZE"] == [OPTIMIZE]


def test_a_later_load_skips_the_old_rows_that_optimize_wrote_into_new_files() -> None:
    commits = read_commits(SILVER)
    optimized = {a["add"]["path"] for a in dict(commits)[OPTIMIZE] if "add" in a}
    taken = {a["path"] for a in files_to_load(commits, 4)}
    assert optimized and taken and not optimized & taken


def test_a_first_load_takes_the_live_files_and_both_ways_give_the_same_rows() -> None:
    commits = read_commits(SILVER)
    optimized = {a["add"]["path"] for a in dict(commits)[OPTIMIZE] if "add" in a}
    live = files_to_load(commits, None)
    assert optimized <= {a["path"] for a in live}

    def rows(adds: list[dict[str, str]]) -> int:
        return sum(json.loads(a["stats"])["numRecords"] for a in adds)

    assert rows(live) == rows(files_to_load(commits, -1)) == 112


def test_files_between_two_versions() -> None:
    whole = list_files(SILVER, None, 6, COLUMNS)
    first, second = list_files(SILVER, None, 4, COLUMNS), list_files(SILVER, 4, 6, COLUMNS)
    assert whole.rows == first.rows + second.rows and second.rows == 40
    assert list_files(SILVER, 6, 6, COLUMNS).files == ()


def test_a_version_that_does_not_exist_is_refused() -> None:
    with pytest.raises(Refused, match="version 7 is asked for"):
        list_files(SILVER, None, 7, COLUMNS)


def test_the_newest_gold_run() -> None:
    run = newest_run(LAKE / "gold/_runs")
    assert (run.run_id, run.cut) == (3, (6, 2, 0, 0))


def test_a_year_that_nanoseconds_cannot_hold_and_utc() -> None:
    """pyarrow reads Spark's INT96 as nanoseconds by default. The year 2999 then becomes another
    year without an error; the first assertion shows it."""
    path = next(SILVER.glob("event_date=2999-01-01/*.parquet"))
    by_default = pq.ParquetFile(path).read(columns=["event_time"]).column(0).cast("int64")
    assert by_default.to_pylist()[0] < 0 or by_default.to_pylist()[0] / 1e9 < 2**33
    (row,) = read_rows(path, {"event_time": "timestamp"})
    assert row == (datetime(2999, 1, 1, tzinfo=UTC),)


def test_a_column_that_an_old_file_lacks_is_null() -> None:
    old = [f for f in list_files(SILVER, None, 1, {"event_id": "string"}).files]
    assert old and "quality_flags" not in pq.read_schema(old[0].path).names
    got = list(read_rows(old[0].path, {"event_id": "string",
                                       "quality_flags": "array<string>"}))
    assert got and all(event_id and flags is None for event_id, flags in got)
