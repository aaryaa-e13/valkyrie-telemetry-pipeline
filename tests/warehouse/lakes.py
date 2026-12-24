"""Copies of the fixture lake at a cut, and the ways to damage one (D6.1)."""

from __future__ import annotations

import json
import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import pyarrow as pa
import pyarrow.parquet as pq

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "warehouse_lake"
SILVER, LATE, RUNS = "silver/game_events", "silver/late_events", "gold/_runs"
# The versions of (silver, late) at each cut, and silver's OPTIMIZE between cut 2 and cut 3.
CUTS = {1: (3, 0), 2: (4, 1), 3: (6, 2)}
OPTIMIZE_VERSION = 5


def lake_at(cut: int, folder: Path) -> Path:
    """A copy whose newest gold run is run `cut`. Silver and late keep their later commits: the
    job goes on after a gold run, and the loader must not read past the cut."""
    lake = folder / f"lake{cut}"
    shutil.copytree(FIXTURE, lake)
    for f in (lake / RUNS / "_delta_log").glob("*.json"):
        if int(f.stem) > 2 * cut:                    # 0 creates; each run adds started, completed
            f.unlink()
    return lake


def commit_file(lake: Path, table: str, version: int) -> Path:
    return lake / table / "_delta_log" / f"{version:020d}.json"


def actions(lake: Path, table: str, version: int) -> list[dict[str, Any]]:
    text = commit_file(lake, table, version).read_text(encoding="utf-8")
    return [json.loads(x) for x in text.splitlines()]


def edit(lake: Path, table: str, version: int,
         change: Callable[[list[dict[str, Any]]], list[dict[str, Any]] | None]) -> None:
    """Rewrites one commit: `change` edits the actions in place, or returns new ones."""
    acts = actions(lake, table, version)
    acts = change(acts) or acts
    commit_file(lake, table, version).write_text(
        "".join(json.dumps(a) + "\n" for a in acts), encoding="utf-8")


def adds(acts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [a["add"] for a in acts if "add" in a]


def rewrite_data(lake: Path, table: str, version: int,
                 change: Callable[[pa.Table], pa.Table]) -> None:
    """Rewrites the first data file that a commit added, and the size in the commit with it. The
    number of rows in the commit stays: that is what the row count check is for."""
    add = adds(actions(lake, table, version))[0]
    path = lake / table / unquote(add["path"])
    with pq.ParquetFile(path, coerce_int96_timestamp_unit="us") as f:
        data = f.read()
    pq.write_table(change(data), path, use_deprecated_int96_timestamps=True)

    def new_size(acts: list[dict[str, Any]]) -> None:
        adds(acts)[0]["size"] = path.stat().st_size

    edit(lake, table, version, new_size)


def set_value(column: str, value: Any, row: int = 0) -> Callable[[pa.Table], pa.Table]:
    def change(data: pa.Table) -> pa.Table:
        values = list(data.column(column).combine_chunks())     # scalars: a time may be any year
        values[row] = value
        i = data.schema.get_field_index(column)
        return data.set_column(i, data.schema.field(i), pa.array(values, data.schema.field(i).type))
    return change
