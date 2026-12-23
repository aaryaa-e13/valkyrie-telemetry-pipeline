"""The cut to load: the one of the newest completed gold run (D6.0, decision 3)."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from common import delta_log
from warehouse.loader.delta_files import list_files
from warehouse.loader.errors import Refused
from warehouse.loader.parquet_rows import read_rows

CUT_COLUMNS = ("silver_version", "late_version", "dlq_version", "resolutions_version")
RUN_COLUMNS = {"run_id": "long", "phase": "string", "cut_source": "string",
               **{c: "long" for c in CUT_COLUMNS}}

OUTPUT_COLUMNS = {"match_results_version": "long", "champion_patch_stats_version": "long"}


@dataclass(frozen=True)
class GoldRun:
    run_id: int
    cut_source: str
    cut: tuple[int, int, int, int]           # in the order of CUT_COLUMNS

    @property
    def silver(self) -> int:
        return self.cut[0]

    @property
    def late(self) -> int:
        return self.cut[1]


def read_runs(table: Path, columns: dict[str, str]) -> list[dict[str, Any]]:
    """Every row of gold/_runs (two per finished run: started, completed); [] without a table."""
    version = delta_log.current_version(table)
    if version is None:
        return []
    return [dict(zip(columns, r, strict=True))
            for f in list_files(table, None, version, columns).files
            for r in read_rows(f.path, columns)]


def run_by_id(table: Path, run_id: int) -> dict[str, Any]:
    """One completed run: its cut, and the versions of the tables that it wrote."""
    rows = [r for r in read_runs(table, {**RUN_COLUMNS, **OUTPUT_COLUMNS})
            if r["run_id"] == run_id and r["phase"] == "completed"]
    if len(rows) != 1:
        raise Refused(f"{table}: {len(rows)} completed rows for gold run {run_id}")
    return {**rows[0], "cut": tuple(rows[0][c] for c in CUT_COLUMNS)}


def newest_run(table: Path) -> GoldRun:
    """The newest gold run. Refused while it is not completed: its tables may be half written, and
    an older run's cut would be a step back."""
    rows = read_runs(table, RUN_COLUMNS)
    if not rows:
        raise Refused(f"{table}: no gold run yet: run make gold first")
    newest = max(int(r["run_id"]) for r in rows)
    done = [r for r in rows if r["run_id"] == newest and r["phase"] == "completed"]
    if len(done) != 1:
        raise Refused(f"gold run {newest} is not completed ({len(done)} completed rows): run make "
                      "gold again, it finishes the run")
    cut = tuple(done[0][c] for c in CUT_COLUMNS)
    if None in cut:
        raise Refused(f"gold run {newest} has no complete cut: {cut}")
    return GoldRun(newest, str(done[0]["cut_source"]), cut)
