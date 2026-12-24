"""Runs of dbt for the warehouse tests, and what they left in the database (D6.2)."""

from __future__ import annotations

import json
import shutil
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import psycopg

from tests.warehouse.checks import rows
from warehouse.dbt_run import PROJECT, run_dbt

TABLES = {"fct_match": "match_id", "fct_player_match": "pick_event_id",
          "champion_patch_stats": "champion_id, patch_version",
          "dim_champion": "champion_key", "dim_patch": "patch_version", "dim_player": "player_id",
          "player_flags": "player_id"}
SEEDS = Path(__file__).resolve().parent / "seeds"      # champions ch_a to ch_f; 14.4 at t(10, 0)
Snapshot = dict[str, list[dict[str, Any]]]


def project_with(seeds: Path, folder: Path) -> Path:
    """A copy of the dbt project with other seeds. Not a seed path that points out of the project:
    dbt writes a compiled copy of each seed to target/run/<that path>, and with ".." in it that
    can be the seed file itself (WHAT_BROKE, Phase 6)."""
    ignored = shutil.ignore_patterns("target", "logs", "seeds")
    shutil.copytree(PROJECT, folder, ignore=ignored, dirs_exist_ok=True)
    shutil.copytree(seeds, folder / "seeds", dirs_exist_ok=True)
    return folder


def newest_load(db: dict[str, Any]) -> int:
    with psycopg.connect(**db) as conn:
        row = conn.execute("select max(load_id) from raw.loads").fetchone()
    assert row and row[0]
    return int(row[0])


def build(db: dict[str, Any], output: Path, prefix: str = "",
          args: Sequence[str] = ("build",), seeds: Path = SEEDS, load: int | None = None
          ) -> dict[str, str]:
    """Runs dbt for one load (default: the newest); returns each step that is not fine, with its
    status. Raises if dbt itself broke."""
    r = run_dbt(args, db, load_id=load or newest_load(db), schema_prefix=prefix, output=output,
                project=project_with(seeds, output / "project"))
    if r.returncode not in (0, 1):
        raise AssertionError(f"dbt exit {r.returncode}: {r.stdout[-3000:]}{r.stderr[-2000:]}")
    results = json.loads((output / "target" / "run_results.json").read_text(encoding="utf-8"))
    bad = {x["unique_id"].split(".")[2]: x["status"] for x in results["results"]
           if x["status"] not in ("success", "pass")}
    assert (r.returncode == 0) == (not bad), r.stdout[-3000:]
    return bad


def snapshot(db: dict[str, Any], prefix: str = "", tables: dict[str, str] | None = None
             ) -> Snapshot:
    with psycopg.connect(**db, options="-c timezone=UTC") as conn:
        return {t: rows(conn, f"select * from {prefix}marts.{t} order by {key}")
                for t, key in (tables or TABLES).items()}


def row_versions(db: dict[str, Any], table: str) -> dict[str, set[str]]:
    """match_id -> Postgres' own row versions (xmin): they change if a row is written again."""
    with psycopg.connect(**db) as conn:
        out: dict[str, set[str]] = {}
        for r in rows(conn, f"select match_id, xmin::text as v from marts.{table}"):
            out.setdefault(r["match_id"], set()).add(r["v"])
        return out
