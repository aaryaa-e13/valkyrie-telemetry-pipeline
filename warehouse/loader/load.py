"""Loads the newest completed gold run's cut of silver and late into Postgres (D6.1).

    .venv/bin/python -m warehouse.loader.load [--lake data/lake]

One transaction per load: take the lock, find the new files, copy silver's rows, copy late's
rows, compare the counts, write one row to raw.loads, commit. So a load is there completely,
with its record, or not at all.

    first load   all files that are live at the cut
    later loads  the files that commits after the last load's cut added with NEW rows
                 (delta_files.py: an OPTIMIZE writes old rows into new files; they are skipped)

The lake is only read. Prints one `LOAD {json}` line.
Exit codes: 0 loaded or up to date, 1 failed, 2 refused. After 1 and 2 nothing was written.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import psycopg

from warehouse.config import ConfigError, WarehouseConfig
from warehouse.loader.delta_files import REBUILD, TableCut, list_files
from warehouse.loader.errors import LoadFailed, Refused
from warehouse.loader.gold_runs import CUT_COLUMNS, GoldRun, newest_run
from warehouse.loader.parquet_rows import read_rows

EXIT_OK, EXIT_FAILED, EXIT_REFUSED = 0, 1, 2
SQL_FOLDER = Path(__file__).resolve().parents[1] / "sql"
LOAD_LOCK = 6001                 # pg_try_advisory_xact_lock: one load at a time
SOURCES = {"silver": "silver/game_events", "late": "silver/late_events"}
GOLD_RUNS = "gold/_runs"
# The columns copied from the lake, with their Delta types; raw.events has the same names.
COLUMNS = {
    "event_id": "string", "event_type": "string", "schema_version": "integer",
    "event_time": "timestamp", "match_id": "string", "match_seq": "integer",
    "patch_version": "string", "region": "string", "player_id": "string",
    "champion_id": "string", "team": "string", "victim_id": "string", "item_id": "string",
    "gold": "long", "winning_team": "string", "duration_s": "integer",
    "quality_flags": "array<string>", "origin": "string", "replay_id": "string",
    "kafka_partition": "integer", "kafka_offset": "long"}
# Known columns that stay in the lake. Any other new column is named in the LOAD line.
NOT_COPIED = {"event_date", "kafka_key", "kafka_topic", "kafka_timestamp", "bronze_ingest_time",
              "silver_query_id", "silver_batch_id", "silver_inserted_at", "watermark_used",
              "lag_behind_wm_ms"}
STEPS = ("silver_copied", "late_copied", "recorded", "committed")


def take_lock(conn: psycopg.Connection[Any]) -> None:
    """One load at a time. Never waits: a second load says so and ends. The lock goes away with
    the transaction, also when its holder is killed."""
    row = conn.execute("select pg_try_advisory_xact_lock(%s)", (LOAD_LOCK,)).fetchone()
    if row != (True,):
        raise Refused("another load is running")


def prepare_database(conn: psycopg.Connection[Any]) -> None:
    """Runs warehouse/sql/*.sql, in name order. Safe to repeat."""
    with conn.transaction():
        take_lock(conn)
        for f in sorted(SQL_FOLDER.glob("*.sql")):
            conn.execute(f.read_text(encoding="utf-8"))          # type: ignore[arg-type]


def last_load(conn: psycopg.Connection[Any]) -> dict[str, Any] | None:
    cur = conn.execute("select * from raw.loads order by load_id desc limit 1")
    row = cur.fetchone()
    return dict(zip([c.name for c in cur.description or ()], row, strict=True)) if row else None


def copy_files(conn: psycopg.Connection[Any], cut: TableCut, source: str, load_id: int) -> None:
    """Copies the files' rows, then asks Postgres how many it has and compares with the log."""
    names = ", ".join([*COLUMNS, "source", "load_id"])
    row: tuple[Any, ...] = ()
    try:
        with conn.cursor().copy(f"copy raw.events ({names}) from stdin") as copy:
            for f in cut.files:
                for row in read_rows(f.path, COLUMNS):
                    copy.write_row((*row, source, load_id))
    except psycopg.DataError as exc:
        bad = [c for c, v in zip(COLUMNS, row, strict=False) if "\x00" in str(v)]
        if not bad:
            raise
        raise Refused(f"{source}: event {row[0]!r}, column {', '.join(bad)}: a NUL character, "
                      "which Postgres cannot store") from exc
    got = conn.execute("select count(*) from raw.events where load_id = %s and source = %s",
                       (load_id, source)).fetchone()
    if got != (cut.rows,):
        raise LoadFailed(f"{source}: Postgres has {got and got[0]} rows of this load, the Delta "
                         f"log says {cut.rows}")


def check_order(last: dict[str, Any], run: GoldRun, cuts: dict[str, TableCut]) -> None:
    """The new cut must continue the last one, in the same tables."""
    before = tuple(last[c] for c in CUT_COLUMNS)
    if any(new < old for new, old in zip(run.cut, before, strict=True)):
        raise Refused(f"gold run {run.run_id}'s cut {run.cut} is older than the last load's "
                      f"{before} (columns: {', '.join(CUT_COLUMNS)})")
    for name, cut in cuts.items():
        if cut.table_id != last[f"{name}_table_id"]:
            raise Refused(f"{name} is another table than at the last load ({cut.table_id}, before "
                          f"{last[f'{name}_table_id']}): the lake was rebuilt. {REBUILD}")


def load(conn: psycopg.Connection[Any], lake: Path,
         after_step: Callable[[str], None] | None = None) -> dict[str, Any]:
    """One load. Raises Refused or LoadFailed; then nothing was written.

    `after_step(name)`: called after each of STEPS. Only tests set it, to kill the process
    at a known moment."""
    step = after_step or (lambda _name: None)
    prepare_database(conn)
    with conn.transaction():
        take_lock(conn)
        last = last_load(conn)
        run = newest_run(lake / GOLD_RUNS)
        if last and tuple(last[c] for c in CUT_COLUMNS) == run.cut:
            return {"status": "up_to_date", "load_id": last["load_id"], **describe(run)}
        cuts = {name: list_files(lake / path, last[f"{name}_version"] if last else None,
                                 getattr(run, name), COLUMNS)
                for name, path in SOURCES.items()}
        if last:
            check_order(last, run, cuts)
        load_id = (last["load_id"] if last else 0) + 1
        for name in SOURCES:
            copy_files(conn, cuts[name], name, load_id)
            step(f"{name}_copied")
        record = {"load_id": load_id, "gold_run_id": run.run_id, "cut_source": run.cut_source,
                  **dict(zip(CUT_COLUMNS, run.cut, strict=True)),
                  **{f"{n}_table_id": c.table_id for n, c in cuts.items()},
                  **{f"{n}_files": len(c.files) for n, c in cuts.items()},
                  **{f"{n}_rows": c.rows for n, c in cuts.items()}}
        conn.execute(f"insert into raw.loads ({', '.join(record)}) values "
                     f"({', '.join(['%s'] * len(record))})", list(record.values()))
        step("recorded")
    step("committed")
    unknown = [f"{n}.{c}" for n, cut in cuts.items() for c in cut.columns
               if c not in COLUMNS and c not in NOT_COPIED]
    return {"status": "loaded", **describe(run), **record, "unknown_columns": unknown}


def describe(run: GoldRun) -> dict[str, Any]:
    return {"gold_run_id": run.run_id, "cut": dict(zip(CUT_COLUMNS, run.cut, strict=True))}


def run_load(connect_args: dict[str, Any], lake: Path) -> tuple[int, dict[str, Any]]:
    """(exit code, what the LOAD line says)."""
    t0 = time.monotonic()
    try:
        with psycopg.connect(**connect_args, application_name="warehouse-loader",
                             autocommit=True) as conn:
            out, code = load(conn, lake), EXIT_OK
    except Refused as exc:
        out, code = {"status": "refused", "why": str(exc)}, EXIT_REFUSED
    except (LoadFailed, psycopg.Error, OSError, ValueError) as exc:
        out, code = {"status": "failed", "error": type(exc).__name__,
                     "why": str(exc).strip()[:500]}, EXIT_FAILED
    return code, {**out, "seconds": round(time.monotonic() - t0, 2)}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Load the newest gold run's cut into Postgres")
    p.add_argument("--lake", type=Path, default=Path("data/lake"))
    a = p.parse_args(argv)
    try:
        args = WarehouseConfig.load().connect_args()
    except ConfigError as exc:
        print("LOAD " + json.dumps({"status": "refused", "why": str(exc)}))
        return EXIT_REFUSED
    code, out = run_load(args, a.lake)
    print("LOAD " + json.dumps(out, default=str))
    return code


if __name__ == "__main__":
    sys.exit(main())
