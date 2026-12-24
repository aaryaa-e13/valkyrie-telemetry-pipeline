"""An incremental build must not be slower than a full one (F5, D6.3b).

200,000 generated events, then a load of 40 new matches. Postgres can check "is this match in the
list?" with a hash table, but only while its estimate of the list fits into work_mem. Above that,
an OR of two lists made it walk a whole list for every event. With the default of 4 MB that comes
somewhere between 200,000 and one million events. work_mem is small here, so that 200,000 events
show what a million do on the real settings."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import psycopg

from tests.warehouse.builds import build
from tests.warehouse.many_rows import EVENTS_PER_MATCH, add_load
from warehouse.loader.load import prepare_database

MATCHES, NEW = 4_000, 40
FACTS = ("fct_match", "fct_player_match")


def seconds(output: Path) -> dict[str, float]:
    results = json.loads((output / "target" / "run_results.json").read_text(encoding="utf-8"))
    times = {r["unique_id"].split(".")[2]: r["execution_time"] for r in results["results"]}
    return {f: round(times[f], 2) for f in FACTS}


def test_a_small_load_builds_faster_than_everything(db: dict[str, Any], tmp_path: Path) -> None:
    models = ("build", "--exclude", "resource_type:test")
    with psycopg.connect(**db, autocommit=True) as conn:
        conn.execute(f"alter database {db['dbname']} set work_mem = '200kB'")   # type: ignore
        prepare_database(conn)
        add_load(conn, 1, 1, MATCHES)
        assert build(db, tmp_path, args=models) == {}
        full = seconds(tmp_path)
        add_load(conn, 2, MATCHES + 1, NEW)
        assert build(db, tmp_path, args=models) == {}
        small = seconds(tmp_path)
        got = conn.execute("select count(*), sum(n_events) from marts.fct_match").fetchone()
        picks = conn.execute("select count(*) from marts.fct_player_match").fetchone()
    assert got == (MATCHES + NEW, (MATCHES + NEW) * EVENTS_PER_MATCH)
    assert picks == ((MATCHES + NEW) * 10,)
    print("TIMES", small, full)
    assert sum(small.values()) < sum(full.values()), f"incremental {small}, full {full}"
