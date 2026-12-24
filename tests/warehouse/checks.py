"""E1 and E2 of the Phase 6 plan (section 11). They share only
common/delta_log.py with the loader (D6.1).

E1: raw.events holds exactly the rows that are live in the lake at the last load's cut, every
    column. The files are listed from the whole log (adds minus removes, common/delta_log.py),
    not from "what was added since", and read a second time.
E2: one row in raw.loads per load, and cuts that only grow.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import psycopg
import pyarrow.parquet as pq

from common.delta_log import live_adds, read_commits
from tests.warehouse.lakes import LATE, SILVER

COLUMNS = ("event_id", "event_type", "schema_version", "event_time", "match_id", "match_seq",
           "patch_version", "region", "player_id", "champion_id", "team", "victim_id",
           "item_id", "gold", "winning_team", "duration_s", "quality_flags", "origin",
           "replay_id", "kafka_partition", "kafka_offset")
CUT = ("silver_version", "late_version", "dlq_version", "resolutions_version")


def rows(conn: psycopg.Connection[Any], sql: str, *args: Any) -> list[dict[str, Any]]:
    cur = conn.execute(sql, args or None)                          # type: ignore[arg-type]
    names = [c.name for c in cur.description or ()]
    return [dict(zip(names, r, strict=True)) for r in cur.fetchall()]


def lake_events(lake: Path, silver: int, late: int) -> list[dict[str, Any]]:
    out = []
    for source, table, version in (("silver", SILVER, silver), ("late", LATE, late)):
        commits = [c for c in read_commits(lake / table) if c[0] <= version]
        for add in live_adds(commits):
            data = pq.read_table(lake / table / unquote(add["path"]),
                                 coerce_int96_timestamp_unit="us")
            for r in data.to_pylist():
                row = {c: r.get(c) for c in COLUMNS}
                if row["event_time"] is not None:
                    row["event_time"] = row["event_time"].replace(tzinfo=UTC)
                out.append({**row, "source": source})
    return out


def gold_table(lake: Path, name: str, version: int) -> list[dict[str, Any]]:
    """Spark's own gold table at one version. Its times get their zone, UTC."""
    table = lake / "gold" / name
    out = []
    for add in live_adds([c for c in read_commits(table) if c[0] <= version]):
        out += pq.read_table(table / unquote(add["path"]),
                             coerce_int96_timestamp_unit="us").to_pylist()
    return [{k: v.replace(tzinfo=UTC) if isinstance(v, datetime) else v for k, v in r.items()}
            for r in out]


def table_problems(what: str, want: list[dict[str, Any]], got: list[dict[str, Any]],
                   key: tuple[str, ...]) -> list[str]:
    """Differences between two lists of rows, both ways, every column of `want`."""
    def by_key(data: list[dict[str, Any]]) -> dict[tuple[Any, ...], dict[str, Any]]:
        return {tuple(r[k] for k in key): r for r in data}

    w, g = by_key(want), by_key(got)
    out = [f"{what}: {n} rows, but {len(k)} keys ({side})"
           for side, n, k in (("expected", len(want), w), ("found", len(got), g)) if n != len(k)]
    out += [f"{what}: missing {k}" for k in w if k not in g]
    out += [f"{what}: too many {k}" for k in g if k not in w]
    out += [f"{what}: {k} {c}: expected {w[k][c]!r}, found {g[k].get(c)!r}"
            for k in w if k in g for c in w[k] if c not in g[k] or g[k][c] != w[k][c]]
    return out


def e1_problems(conn: psycopg.Connection[Any], lake: Path) -> list[str]:
    last = rows(conn, "select * from raw.loads order by load_id desc limit 1")[0]
    want = lake_events(lake, last["silver_version"], last["late_version"])
    got = rows(conn, f"select {', '.join(COLUMNS)}, source from raw.events")
    return table_problems("raw.events", want, got, ("event_id",))


def e2_problems(conn: psycopg.Connection[Any], first: int = 1) -> list[str]:
    """`first`: the first load id; after a rebuild it is not 1, because ids go on (D6.4)."""
    loads = rows(conn, "select * from raw.loads order by load_id")
    out = [f"load ids {[x['load_id'] for x in loads]}"] \
        if [x["load_id"] for x in loads] != list(range(first, first + len(loads))) else []
    for a, b in zip(loads, loads[1:], strict=False):
        cut_a, cut_b = (tuple(x[c] for c in CUT) for x in (a, b))
        if cut_a == cut_b or any(x > y for x, y in zip(cut_a, cut_b, strict=True)):
            out.append(f"cut of load {b['load_id']} does not grow: {cut_a} -> {cut_b}")
    counted = rows(conn, "select load_id, count(*) filter (where source = 'silver') as silver, "
                         "count(*) filter (where source = 'late') as late "
                         "from raw.events group by load_id")
    got = {x["load_id"]: (x["silver"], x["late"]) for x in counted}
    want = {x["load_id"]: (x["silver_rows"], x["late_rows"]) for x in loads}
    out += [f"load {i}: recorded {want.get(i)}, stored {got.get(i, (0, 0))}"
            for i in sorted(want.keys() | got.keys()) if want.get(i) != got.get(i, (0, 0))]
    return out
