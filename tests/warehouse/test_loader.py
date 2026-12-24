"""The loader on the fixture lake: E1 and E2 after 1, 2 and 3 loads, and its own checks (D6.1)."""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

import psycopg
import pytest

from tests.warehouse import fixture_rows as fx
from tests.warehouse.checks import COLUMNS, e1_problems, e2_problems, rows, table_problems
from tests.warehouse.lakes import CUTS, LATE, SILVER, edit, lake_at, rewrite_data
from warehouse.loader import delta_files
from warehouse.loader.load import run_load

Conn = psycopg.Connection[Any]


def loaded(db: dict[str, Any], lake: Path) -> dict[str, Any]:
    code, out = run_load(db, lake)
    assert (code, out["status"]) == (0, "loaded"), out
    return out


def raw(conn: Conn) -> list[dict[str, Any]]:
    return rows(conn, f"select {', '.join(COLUMNS)}, source from raw.events order by event_id")


def test_e1_and_e2_after_one_two_and_three_loads(db: dict[str, Any], conn: Conn,
                                                 tmp_path: Path) -> None:
    for n in (1, 2, 3):
        lake = lake_at(n, tmp_path)
        out = loaded(db, lake)
        assert out["load_id"] == n
        assert (out["silver_version"], out["late_version"]) == CUTS[n]
        assert e1_problems(conn, lake) == []
        assert e2_problems(conn) == []
        # and against the rows that Spark was given, not only against the files
        want = [{c: r[c] for c in (*COLUMNS, "source")} for r in fx.lake_rows(n)]
        assert table_problems("rows given to Spark", want, raw(conn), ("event_id",)) == []


def test_one_load_of_cut_3_equals_the_three_loads(db: dict[str, Any], conn: Conn,
                                                  tmp_path: Path) -> None:
    for n in (1, 2, 3):
        loaded(db, lake_at(n, tmp_path))
    three = raw(conn)
    conn.execute("drop schema raw cascade")
    out = loaded(db, tmp_path / "lake3")
    assert out["load_id"] == 1
    assert raw(conn) == three and len(three) == len(fx.ROWS_AT[3])


def test_the_same_cut_again_is_up_to_date(db: dict[str, Any], conn: Conn, tmp_path: Path) -> None:
    lake = lake_at(2, tmp_path)
    loaded(db, lake)
    before = raw(conn), rows(conn, "select * from raw.loads")
    code, out = run_load(db, lake)
    assert (code, out["status"], out["load_id"]) == (0, "up_to_date", 1)
    assert (raw(conn), rows(conn, "select * from raw.loads")) == before


def test_empty_text_null_and_empty_list_stay_apart(db: dict[str, Any], conn: Conn,
                                                   tmp_path: Path) -> None:
    loaded(db, lake_at(3, tmp_path))
    got = {r["event_id"]: r for r in raw(conn)}
    assert (got["m17-1"]["victim_id"], got["m17-1"]["item_id"]) == ("", "")
    assert (got["m17-2"]["victim_id"], got["m17-2"]["item_id"]) == (None, None)
    assert got["m17-2"]["quality_flags"] == []                 # checked, no flag
    assert got["m11-1"]["quality_flags"] is None               # written before Phase 3
    assert got["m17-8"]["quality_flags"] == fx.ODD_FLAGS       # "" and "NULL" as list elements
    assert got["m17-9"]["item_id"] == fx.ODD
    assert got["m17-11"]["item_id"] == "NULL"                  # the word, not a NULL
    assert got["m17-12"]["event_time"] == fx.FAR_FUTURE


def test_the_lake_is_only_read(db: dict[str, Any], tmp_path: Path) -> None:
    lake = lake_at(3, tmp_path)

    def listing() -> list[tuple[str, int, int, bytes]]:
        return sorted((str(f), f.stat().st_size, f.stat().st_mtime_ns, f.read_bytes())
                      for f in lake.rglob("*") if f.is_file())

    before = listing()
    loaded(db, lake)
    assert listing() == before


# --- planted faults: exactly the named check must stop the load -----------------------------

def nothing_written(conn: Conn, before: tuple[Any, Any]) -> bool:
    return (raw(conn), rows(conn, "select * from raw.loads")) == before


@pytest.mark.parametrize("first_cut", [None, 2])
def test_a_loader_that_takes_every_added_file_fails(
        db: dict[str, Any], conn: Conn, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        first_cut: int | None) -> None:
    """The OPTIMIZE between cut 2 and cut 3 wrote old rows into new files."""
    if first_cut:
        loaded(db, lake_at(first_cut, tmp_path))
    else:
        run_load(db, tmp_path)                          # refused, but the tables exist
    before = raw(conn), rows(conn, "select * from raw.loads")
    monkeypatch.setattr(delta_files, "files_to_load", lambda commits, since: [
        a["add"] for v, acts in commits for a in acts
        if "add" in a and (since is None or v > since)])
    code, out = run_load(db, lake_at(3, tmp_path))
    assert (code, out["error"]) == (1, "UniqueViolation")
    assert nothing_written(conn, before)


def test_a_data_file_with_a_row_less_than_its_commit_says(
        db: dict[str, Any], conn: Conn, tmp_path: Path) -> None:
    loaded(db, lake_at(1, tmp_path))
    before = raw(conn), rows(conn, "select * from raw.loads")
    lake = lake_at(2, tmp_path)
    rewrite_data(lake, SILVER, 4, lambda data: data.slice(1))
    code, out = run_load(db, lake)
    assert (code, out["error"]) == (1, "LoadFailed")
    assert "silver" in out["why"] and "rows" in out["why"]
    assert nothing_written(conn, before)


def test_the_same_event_in_silver_and_in_late(db: dict[str, Any], conn: Conn,
                                              tmp_path: Path) -> None:
    from tests.warehouse.lakes import set_value

    loaded(db, lake_at(1, tmp_path))
    before = raw(conn), rows(conn, "select * from raw.loads")
    lake = lake_at(2, tmp_path)
    rewrite_data(lake, LATE, 1, set_value("event_id", "m01-1"))
    code, out = run_load(db, lake)
    assert (code, out["error"]) == (1, "UniqueViolation")
    assert nothing_written(conn, before)


def test_e1_finds_a_deleted_row_and_a_changed_value(db: dict[str, Any], conn: Conn,
                                                    tmp_path: Path) -> None:
    lake = lake_at(3, tmp_path)
    loaded(db, lake)
    conn.execute("delete from raw.events where event_id = 'm01-4'")
    assert e1_problems(conn, lake) == ["raw.events: missing ('m01-4',)"]
    assert e2_problems(conn) == ["load 1: recorded (112, 9), stored (111, 9)"]
    conn.execute("drop schema raw cascade")
    loaded(db, lake)
    conn.execute("update raw.events set victim_id = null where event_id = 'm17-1'")
    assert e1_problems(conn, lake) == [
        "raw.events: ('m17-1',) victim_id: expected '', found None"]
    assert e2_problems(conn) == []


def test_e2_finds_a_cut_that_does_not_grow(db: dict[str, Any], conn: Conn,
                                           tmp_path: Path) -> None:
    for n in (1, 2):
        loaded(db, lake_at(n, tmp_path))
    conn.execute("update raw.loads set late_version = 0 where load_id = 2")
    conn.execute("update raw.loads set late_version = 1 where load_id = 1")
    assert [p for p in e2_problems(conn) if "does not grow" in p] == [
        "cut of load 2 does not grow: (3, 1, 0, 0) -> (4, 0, 0, 0)"]


def test_a_missing_middle_commit_is_refused(db: dict[str, Any], tmp_path: Path) -> None:
    lake = lake_at(3, tmp_path)
    shutil.move(lake / SILVER / "_delta_log" / f"{2:020d}.json", tmp_path / "gone.json")
    assert run_load(db, lake)[0] == 2


def test_an_unknown_new_column_is_loaded_around_but_reported(db: dict[str, Any],
                                                             tmp_path: Path) -> None:
    """A column that the loader does not know must not vanish in silence."""
    lake = lake_at(1, tmp_path)

    def add_column(acts: list[dict[str, Any]]) -> None:
        import json

        for a in acts:
            if "metaData" in a:
                s = json.loads(a["metaData"]["schemaString"])
                s["fields"].append({"name": "ping_ms", "type": "integer", "nullable": True,
                                    "metadata": {}})
                a["metaData"]["schemaString"] = json.dumps(s)

    edit(lake, SILVER, 2, add_column)
    assert loaded(db, lake)["unknown_columns"] == ["silver.ping_ms"]
    assert loaded_unknown(db, lake_at(2, tmp_path)) == []


def loaded_unknown(db: dict[str, Any], lake: Path) -> list[str]:
    return list(loaded(db, lake)["unknown_columns"])
