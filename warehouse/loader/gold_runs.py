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


def newest_run(table: Path) -> GoldRun:
    """The newest gold run. Refused while it is not completed: its tables may be half written, and
    an older run's cut would be a step back."""
    version = delta_log.current_version(table)
    rows: list[dict[str, Any]] = []
    if version is not None:
        for f in list_files(table, None, version, RUN_COLUMNS).files:
            rows += [dict(zip(RUN_COLUMNS, r, strict=True))
                     for r in read_rows(f.path, RUN_COLUMNS)]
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
