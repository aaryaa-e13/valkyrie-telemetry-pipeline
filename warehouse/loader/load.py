"""Loads the newest completed gold run's cut of silver and late into Postgres (D6.1).

    make warehouse-load      (warehouse/pipeline.py; `make warehouse` runs all the steps)

One transaction per load: take the lock, find the new files, copy silver's rows, copy late's
rows, compare the counts, write one row to raw.loads, commit. So a load is there completely,
with its record, or not at all.

    first load   all files that are live at the cut
    later loads  the files that commits after the last load's cut added with NEW rows
                 (delta_files.py: an OPTIMIZE writes old rows into new files; they are skipped)

The lake is only read. If a load fails or is refused, nothing was written.
"""

from __future__ import annotations

import hashlib
import time
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from warehouse.loader.delta_files import REBUILD, TableCut, list_files, table_id_at
from warehouse.loader.errors import Busy, LoadFailed, Refused
from warehouse.loader.gold_runs import CUT_COLUMNS, GoldRun, newest_run
from warehouse.loader.parquet_rows import UnreadableValue, read_rows

EXIT_OK, EXIT_FAILED, EXIT_REFUSED = 0, 1, 2
SQL_FOLDER = Path(__file__).resolve().parents[1] / "sql"
SCHEMAS = ["raw", "staging", "marts", "ops"]              # what the SQL files create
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
# What the quality gates let through and the warehouse cannot hold (F3). KEYS: keys or indexed
# columns of our tables; Postgres' index takes at most 2,704 bytes. MAX_GOLD: nine million
# purchases of one match still fit into a bigint.
KEYS = {"event_id", "match_id", "player_id", "champion_id", "patch_version"}
MAX_KEY = 200
MAX_GOLD = 10**12
STEPS = ("silver_copied", "late_copied", "recorded", "committed")


def take_lock(conn: psycopg.Connection[Any]) -> None:
    """One load at a time. Never waits: a second load says so and ends. The lock goes away with
    the transaction, also when its holder is killed."""
    row = conn.execute("select pg_try_advisory_xact_lock(%s)", (LOAD_LOCK,)).fetchone()
    if row != (True,):
        raise Busy("another load is running")


def prepare_database(conn: psycopg.Connection[Any]) -> bool:
    """Runs warehouse/sql/*.sql, in name order, and says whether it did. Safe to repeat, but only
    done if a file changed or a schema is gone: "create or replace view" waits for everybody who
    reads ops.status (D6.6b). The files' hash stands in the database's comment, because a copy of
    a database gets neither its comment nor its rights, and needs the files again."""
    files = {f.name: f.read_text(encoding="utf-8") for f in sorted(SQL_FOLDER.glob("*.sql"))}
    note = "warehouse/sql " + hashlib.sha256(repr(files).encode()).hexdigest()[:16]
    row = conn.execute(
        "select shobj_description(oid, 'pg_database') = %s and (select count(*) from pg_namespace "
        "where nspname = any(%s)) = %s, datname from pg_database "
        "where datname = current_database()", (note, SCHEMAS, len(SCHEMAS))).fetchone()
    assert row
    if row[0]:
        return False
    with conn.transaction():
        take_lock(conn)
        for text in files.values():
            conn.execute(text)                                     # type: ignore[arg-type]
        conn.execute(sql.SQL("comment on database {} is {}").format(
            sql.Identifier(row[1]), sql.Literal(note)))
    return True


def last_load(conn: psycopg.Connection[Any]) -> dict[str, Any] | None:
    cur = conn.execute("select * from raw.loads order by load_id desc limit 1")
    row = cur.fetchone()
    return dict(zip([c.name for c in cur.description or ()], row, strict=True)) if row else None


def unstorable(row: Sequence[Any]) -> tuple[str, str] | None:
    """(column, reason) of the first value that Postgres or a table's key cannot hold."""
    for (name, kind), value in zip(COLUMNS.items(), row, strict=True):
        if value is None:
            continue
        if kind == "string" and "\x00" in value or (
                kind == "array<string>" and any(x and "\x00" in x for x in value)):
            return name, "a NUL character, which Postgres cannot store"
        if name in KEYS and len(value) > MAX_KEY:
            return name, f"{len(value)} characters; it is a key, so at most {MAX_KEY}"
        if name == "gold" and value > MAX_GOLD:
            return name, f"gold {value} is over {MAX_GOLD}; a match's sum may not fit"
    return None


def storable_rows(path: Path, source: str) -> Iterator[tuple[Any, ...]]:
    """The file's rows. Refuses the first one with a value that the warehouse cannot hold: the
    quality gates accept more than Postgres does (F3, D6.3b)."""
    def refuse(event_id: Any, column: str, reason: str) -> Refused:
        shown = str(event_id)
        shown = shown if len(shown) <= 60 else f"{shown[:40]}... ({len(shown)} characters)"
        return Refused(f"{source}: event {shown!r}, column {column}: {reason}. Silver holds this "
                       "event, the warehouse cannot. Nothing was loaded")
    try:
        for row in read_rows(path, COLUMNS):
            if problem := unstorable(row):
                raise refuse(row[0], *problem)
            yield row
    except UnreadableValue as exc:
        raise refuse(exc.first, exc.column, exc.reason) from exc


def copy_files(conn: psycopg.Connection[Any], cut: TableCut, source: str, load_id: int) -> None:
    """Copies the files' rows, then asks Postgres how many it has and compares with the log."""
    names = ", ".join([*COLUMNS, "source", "load_id"])
    with conn.cursor().copy(f"copy raw.events ({names}) from stdin") as copy:
        for f in cut.files:
            for row in storable_rows(f.path, source):
                copy.write_row((*row, source, load_id))
    got = conn.execute("select count(*) from raw.events where load_id = %s and source = %s",
                       (load_id, source)).fetchone()
    if got != (cut.rows,):
        raise LoadFailed(f"{source}: Postgres has {got and got[0]} rows of this load, the Delta "
                         f"log says {cut.rows}")


def next_load_id(conn: psycopg.Connection[Any]) -> int:
    """Never an id that was used before, not even after a rebuild: the marts and ops remember
    load ids, and "newer than load 7" must stay true (D6.4)."""
    row = conn.execute("select greatest((select max(load_id) from raw.loads), "
                       "(select max(load_id) from ops.builds), 0) + 1").fetchone()
    assert row
    return int(row[0])


def replace_warehouse(conn: psycopg.Connection[Any], lake: Path) -> dict[str, Any]:
    """The whole warehouse again, from the newest gold run's cut, in one transaction: the old
    tables, or the new events with no marts yet. dbt builds the marts afterwards. Drops only our
    own schemas raw, staging and marts; ops keeps its history, and load ids go on.
    The same transaction notes the new load in ops.builds. The marts are empty now, and if this
    run is killed before dbt starts, ops.status must not say "released" (D6.6b)."""
    prepare_database(conn)
    with conn.transaction():
        load_id = next_load_id(conn)
        conn.execute("drop schema raw, staging, marts cascade")
        out = load(conn, lake, first_id=load_id)
        conn.execute("insert into ops.builds (load_id) values (%s)", (load_id,))
    return {**out, "status": "reloaded"}


def continues(last: dict[str, Any], run: GoldRun, lake: Path) -> bool:
    """False: the cut is the last load's cut. Refused: another lake, or an older cut.

    The table ids come first. Version numbers start again in a rebuilt lake, so there they mean
    nothing: equal ones would look like "up to date", lower ones like "older" (F2, D6.3b)."""
    for name, path in SOURCES.items():
        now, before = (table_id_at(lake / path, getattr(run, name), COLUMNS),
                       last[f"{name}_table_id"])
        if now != before:
            raise Refused(f"{name} is another table than at the last load ({now}, before "
                          f"{before}): the lake was rebuilt. {REBUILD}")
    old_cut = tuple(last[c] for c in CUT_COLUMNS)
    if any(new < old for new, old in zip(run.cut, old_cut, strict=True)):
        raise Refused(f"gold run {run.run_id}'s cut {run.cut} is older than the last load's "
                      f"{old_cut} (columns: {', '.join(CUT_COLUMNS)})")
    return run.cut != old_cut


def load(conn: psycopg.Connection[Any], lake: Path,
         after_step: Callable[[str], None] | None = None, first_id: int | None = None
         ) -> dict[str, Any]:
    """One load. Raises Busy, Refused or LoadFailed; then nothing was written.

    `after_step(name)`: called after each of STEPS. Only tests set it, to kill the process
    at a known moment. `first_id`: a rebuild's id, which must be read before ops forgets it."""
    step = after_step or (lambda _name: None)
    prepare_database(conn)
    with conn.transaction():
        take_lock(conn)
        last = last_load(conn)
        run = newest_run(lake / GOLD_RUNS)
        if last and not continues(last, run, lake):
            return {"status": "up_to_date", "load_id": last["load_id"], **describe(run)}
        cuts = {name: list_files(lake / path, last[f"{name}_version"] if last else None,
                                 getattr(run, name), COLUMNS)
                for name, path in SOURCES.items()}
        load_id = first_id or next_load_id(conn)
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
    except Busy as exc:
        out, code = {"status": "busy", "why": str(exc)}, EXIT_FAILED
    except (LoadFailed, psycopg.Error, OSError, ValueError) as exc:
        out, code = {"status": "failed", "error": type(exc).__name__,
                     "why": str(exc).strip()[:500]}, EXIT_FAILED
    return code, {**out, "seconds": round(time.monotonic() - t0, 2)}
