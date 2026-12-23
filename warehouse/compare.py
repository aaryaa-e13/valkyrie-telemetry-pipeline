"""Do the marts equal gold at a load's cut? (Phase 6, D6.4)

Gold is Spark's, the marts are SQL's, from the same events. Every row and column is compared, both
ways and exactly. Gold is read here with pyarrow and never enters Postgres, so no SQL can copy it.
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

import psycopg

from common import delta_log
from warehouse.loader.delta_files import check_columns, commits_until, data_file
from warehouse.loader.errors import Refused
from warehouse.loader.gold_runs import CUT_COLUMNS, run_by_id
from warehouse.loader.parquet_rows import read_rows

MATCH_COLUMNS = {
    "match_id": "string", "patch_version": "string", "n_patches": "long", "region": "string",
    "start_time": "timestamp", "end_time": "timestamp", "duration_s": "integer",
    "winning_team": "string", "blue_picks": "long", "red_picks": "long", "n_events": "long",
    "n_late": "long", "n_replayed": "long", "n_flagged": "long", "flags": "array<string>",
    "x_checks": "array<string>", "complete": "boolean"}
STAT_COLUMNS = {"champion_id": "string", "patch_version": "string", "games": "long",
                "wins": "long", "win_rate": "double", "games_with_flags": "long"}
# mart -> (gold's table, its version in gold/_runs, its columns, how many of them are the key)
TABLES = {"fct_match": ("match_results", "match_results_version", MATCH_COLUMNS, 1),
          "champion_patch_stats": ("champion_patch_stats", "champion_patch_stats_version",
                                   STAT_COLUMNS, 2)}
SHOWN = 10
Row = tuple[Any, ...]


def differences(columns: Sequence[str], n_key: int, gold: Sequence[Row], marts: Sequence[Row]
                ) -> list[str]:
    """One text per missing, extra or doubled row and per different value. Nothing compared is a
    difference too: two empty tables would otherwise be "equal" (they mean a lost cut)."""
    if not gold:
        return ["gold has no rows: nothing was compared"]
    g, m = ({row[:n_key]: row for row in rows} for rows in (gold, marts))
    out = [f"{len(rows) - len(keys)} doubled keys in {name}"
           for name, rows, keys in (("gold", gold, g), ("the marts", marts, m))
           if len(rows) != len(keys)]
    out += [f"{k}: only in gold" for k in g if k not in m]
    out += [f"{k}: only in the marts" for k in m if k not in g]
    out += [f"{k} {c}: gold {a!r}, marts {b!r}" for k in g if k in m
            for c, a, b in zip(columns, g[k], m[k], strict=True) if a != b]
    return out


def gold_rows(table: Path, version: int, columns: dict[str, str]) -> list[Row]:
    """One gold table at one version. Gold replaces its rows on every run, so removes are fine
    here; an unknown Delta feature or a file that is gone is still refused."""
    commits = commits_until(table, version, append_only=False)
    check_columns(table, commits, columns)
    return [row for add in delta_log.live_adds(commits)
            for row in read_rows(data_file(table, add).path, columns)]


def compare(conn: psycopg.Connection[Any], lake: Path, load: dict[str, Any]) -> dict[str, Any]:
    """`load`: its row in raw.loads. Compared with the gold run of THAT load, at the versions
    that this run noted: gold may have run again since."""
    run = run_by_id(lake / "gold/_runs", load["gold_run_id"])
    if run["cut"] != tuple(load[c] for c in CUT_COLUMNS):
        raise Refused(f"gold run {load['gold_run_id']} has the cut {run['cut']}, load "
                      f"{load['load_id']} another one: the lake was rebuilt")
    out: dict[str, Any] = {"rows": {}, "differences": 0, "first": []}
    with conn.transaction():
        conn.execute("set transaction isolation level repeatable read, read only")
        for mart, (name, version, columns, n_key) in TABLES.items():
            gold = gold_rows(lake / "gold" / name, run[version], columns)
            marts = conn.execute(
                f"select {', '.join(columns)} from marts.{mart}").fetchall()  # type: ignore
            found = differences(list(columns), n_key, gold, marts)
            out["rows"][mart] = len(marts)
            out["differences"] += len(found)
            out["first"] += [f"{mart}: {x}" for x in found[:SHOWN]]
    return out
