"""The tables and columns that the pages use. Both sources give exactly these."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

TEXT, WHOLE, REAL, YES_NO = pa.string(), pa.int64(), pa.float64(), pa.bool_()
TIME = pa.timestamp("us", tz="UTC")
TABLES: dict[str, dict[str, pa.DataType]] = {
    "marts.champion_patch_stats": {
        "champion_id": TEXT, "patch_version": TEXT, "games": WHOLE, "wins": WHOLE,
        "win_rate": REAL, "games_with_flags": WHOLE},
    "marts.dim_patch": {"patch_version": TEXT, "released_at": TIME},
    "marts.fct_match": {
        "match_id": TEXT, "patch_version": TEXT, "region": TEXT, "start_time": TIME,
        "duration_s": WHOLE, "winning_team": TEXT, "n_events": WHOLE, "n_late": WHOLE,
        "n_replayed": WHOLE, "x_checks": pa.list_(TEXT), "complete": YES_NO,
        "kills_without_player": WHOLE, "deaths_without_player": WHOLE,
        "purchases_without_player": WHOLE},
    "marts.fct_player_match": {
        "match_id": TEXT, "picked_at": TIME, "player_id": TEXT, "champion_id": TEXT, "team": TEXT,
        "kills": WHOLE, "deaths": WHOLE, "items": WHOLE, "gold_spent": WHOLE},
    "marts.player_flags": {
        "player_id": TEXT, "n_matches": WHOLE, "kills": WHOLE, "expected_kills": REAL,
        "score": REAL, "flagged": YES_NO, "rule_version": WHOLE},
    "ops.flag_changes": {
        "change_id": WHOLE, "build_id": WHOLE, "player_id": TEXT, "flagged": YES_NO,
        "score_before": REAL, "score_after": REAL, "matches_before": WHOLE,
        "matches_after": WHOLE, "changed_at": TIME}}


@dataclass(frozen=True)
class Release:
    """What ops says about the build that the numbers come from."""

    build_id: int
    load_id: int
    gold_run_id: int
    released_at: datetime
    equal: bool                       # the comparison with Spark's gold found no difference


@dataclass(frozen=True)
class Answer:
    """All tables of one release. `note`: why these may not be the newest numbers."""

    release: Release
    tables: dict[str, pa.Table]
    note: str = ""

    def rows(self, table: str) -> list[dict[str, Any]]:
        return list(self.tables[table].to_pylist())

    def rows_where(self, table: str, column: str, value: str) -> list[dict[str, Any]]:
        t = self.tables[table]
        return list(t.filter(pc.equal(t.column(column), value)).to_pylist())

    def with_note(self, note: str) -> Answer:
        return replace(self, note=note)


def as_table(name: str, rows: Iterable[Sequence[Any]]) -> pa.Table:
    """Rows in the order of the columns above. A value of another type is an error, not a guess."""
    columns = TABLES[name]
    data = list(rows)
    return pa.table({c: pa.array([r[i] for r in data], kind)
                     for i, (c, kind) in enumerate(columns.items())}, pa.schema(columns))
