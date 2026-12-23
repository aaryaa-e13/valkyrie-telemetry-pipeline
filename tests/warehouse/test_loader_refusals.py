"""Every reason for which the loader refuses: exit 2, and nothing written (D6.1).

Each case damages a copy of the fixture lake at cut 2, after cut 1 was loaded."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import psycopg
import pytest

from tests.warehouse.checks import rows
from tests.warehouse.lakes import (
    LATE,
    RUNS,
    SILVER,
    actions,
    adds,
    commit_file,
    edit,
    lake_at,
    rewrite_data,
    set_value,
)
from warehouse.loader.load import LOAD_LOCK, run_load

Acts = list[dict[str, Any]]


def first(kind: str, acts: Acts) -> dict[str, Any]:
    return next(a[kind] for a in acts if kind in a)


def in_commit(table: str, version: int, change: Callable[[Acts], Any]) -> Callable[[Path], None]:
    def damage(lake: Path) -> None:
        def run(acts: Acts) -> None:
            change(acts)
        edit(lake, table, version, run)
    return damage


def schema(change: Callable[[list[dict[str, Any]]], None]) -> Callable[[Acts], None]:
    def run(acts: Acts) -> None:
        meta = first("metaData", acts)
        s = json.loads(meta["schemaString"])
        change(s["fields"])
        meta["schemaString"] = json.dumps(s)
    return run


def data_file(lake: Path) -> Path:
    return lake / SILVER / unquote(adds(actions(lake, SILVER, 4))[0]["path"])


def drop_stats(acts: Acts) -> None:
    del adds(acts)[0]["stats"]


def rename_gold(fields: list[dict[str, Any]]) -> None:
    next(f for f in fields if f["name"] == "gold")["name"] = "gold_spent"


def gold_as_text(fields: list[dict[str, Any]]) -> None:
    next(f for f in fields if f["name"] == "gold")["type"] = "string"


def truncate_file(lake: Path) -> None:
    f = data_file(lake)
    f.write_bytes(f.read_bytes()[:-100])


CASES: dict[str, tuple[Callable[[Path], Any], str]] = {
    "the newest gold run is not finished":
        (lambda lake: commit_file(lake, RUNS, 4).unlink(), "gold run 2 is not completed"),
    "a data-changing remove":
        (in_commit(SILVER, 4, lambda a: a.append({"remove": {
            "path": "x.parquet", "dataChange": True}})), "removes rows"),
    "a deletion vector":
        (in_commit(SILVER, 4, lambda a: adds(a)[0].update(
            deletionVector={"storageType": "u", "cardinality": 1})), "deletion vector"),
    "a newer reader version":
        (in_commit(SILVER, 0, lambda a: first("protocol", a).update(minReaderVersion=2)),
         "protocol"),
    "a table feature":
        (in_commit(SILVER, 4, lambda a: a.append({"protocol": {
            "minReaderVersion": 3, "minWriterVersion": 7,
            "readerFeatures": ["deletionVectors"], "writerFeatures": ["deletionVectors"]}})),
         "protocol"),
    "an unknown action":
        (in_commit(LATE, 1, lambda a: a.append({"cdc": {"path": "x"}})), "'cdc'"),
    "an added file without a row count": (in_commit(SILVER, 4, drop_stats), "numRecords"),
    "the same file added twice":
        (in_commit(SILVER, 4, lambda a: a.append({"add": dict(adds(a)[0])})), "added twice"),
    "a data file is gone": (lambda lake: data_file(lake).unlink(), "is gone"),
    "a data file has another size": (truncate_file, "bytes"),
    "a column that the loader needs is missing":
        (in_commit(SILVER, 2, schema(rename_gold)), "gold"),
    "a column has another type": (in_commit(SILVER, 2, schema(gold_as_text)), "gold"),
    "a needed column is a partition column":
        (in_commit(SILVER, 2, lambda a: first("metaData", a).update(
            partitionColumns=["region"])), "partition"),
    "the table was rebuilt (another id)":
        (lambda lake: [edit(lake, SILVER, v, lambda a: [
            {"metaData": {**x["metaData"], "id": "another"}} if "metaData" in x else x
            for x in a]) for v in (0, 1, 2)], "another table"),
    "the id changes inside the log":
        (in_commit(SILVER, 2, lambda a: first("metaData", a).update(id="another")), "id"),
    "the cut is newer than the table":
        (lambda lake: [commit_file(lake, SILVER, v).unlink() for v in (4, 5, 6)], "version"),
    "a character that Postgres cannot store":
        (lambda lake: rewrite_data(lake, SILVER, 4, set_value("item_id", "a\x00b")), "NUL"),
}


def state(conn: psycopg.Connection[Any]) -> tuple[Any, Any]:
    return (rows(conn, "select * from raw.events order by event_id"),
            rows(conn, "select * from raw.loads"))


@pytest.mark.parametrize("name", CASES)
def test_refused_and_nothing_written(name: str, db: dict[str, Any],
                                     conn: psycopg.Connection[Any], tmp_path: Path) -> None:
    damage, why = CASES[name]
    assert run_load(db, lake_at(1, tmp_path))[0] == 0
    before = state(conn)
    lake = lake_at(2, tmp_path)
    damage(lake)
    code, out = run_load(db, lake)
    assert (code, out["status"]) == (2, "refused"), out
    assert why in out["why"], out["why"]
    assert state(conn) == before


def test_an_older_cut_is_refused(db: dict[str, Any], conn: psycopg.Connection[Any],
                                 tmp_path: Path) -> None:
    assert run_load(db, lake_at(3, tmp_path))[0] == 0
    before = state(conn)
    code, out = run_load(db, lake_at(2, tmp_path))
    assert (code, out["status"]) == (2, "refused") and "older" in out["why"]
    assert state(conn) == before


def test_no_gold_run_at_all(db: dict[str, Any], tmp_path: Path) -> None:
    lake = lake_at(1, tmp_path)
    for v in (1, 2):
        commit_file(lake, RUNS, v).unlink()
    for case in (lake, tmp_path / "nothing"):
        code, out = run_load(db, case)
        assert (code, out["status"]) == (2, "refused") and "make gold" in out["why"], out


def test_a_second_load_at_the_same_time(db: dict[str, Any], conn: psycopg.Connection[Any],
                                        tmp_path: Path) -> None:
    lake = lake_at(1, tmp_path)
    conn.execute("select pg_advisory_lock(%s)", (LOAD_LOCK,))
    code, out = run_load(db, lake)
    assert (code, out["status"]) == (2, "refused") and "another load" in out["why"]
    conn.execute("select pg_advisory_unlock(%s)", (LOAD_LOCK,))
    assert run_load(db, lake)[0] == 0
