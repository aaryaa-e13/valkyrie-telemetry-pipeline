"""Follow a Delta table's log: read each commit once, and know the live rows after the newest one.

Only the JSON commits, as `common/delta_log.py` (which this uses to read one commit). The harness
replays the whole log for every question; a scrape every 15 s must not.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import pyarrow.parquet as pq

from common.delta_log import COMMIT_RE, DeltaLogError, read_commit

Action = dict[str, Any]


class DeltaTail:
    """`advance()` reads what is new. `version` is None while the table has no commit."""

    def __init__(self, table: Path, on_data: Callable[[Path], None] | None = None) -> None:
        """`on_data` gets each new data file once. Files that a compaction or a merge writes again
        hold old rows too, so what it does must be repeatable (sets, or rows by their key)."""
        self.table, self.on_data = table, on_data
        self.version: int | None = None
        self.committed_ms = 0
        self._live: dict[str, int] = {}

    @property
    def rows(self) -> int:
        return sum(self._live.values())

    def _new_versions(self) -> Iterator[int]:
        log = self.table / "_delta_log"
        if not log.is_dir():
            return
        there = sorted(int(f.name[:20]) for f in log.iterdir() if COMMIT_RE.match(f.name))
        first = 0 if self.version is None else self.version + 1
        if self.version is not None and self.version not in there:
            raise DeltaLogError(f"{log}: commit {self.version} is gone; was the table made again?")
        new = [v for v in there if v >= first]
        if new != list(range(first, first + len(new))):
            raise DeltaLogError(f"{log}: a commit is missing between {first} and {new[-1]}")
        yield from new

    def advance(self) -> None:
        """All new commits, one after the other. A commit that cannot be read whole raises, and is
        read again at the next call: nothing of it is remembered."""
        for version in self._new_versions():
            try:
                actions = read_commit(self.table, version)
            except json.JSONDecodeError as exc:
                raise DeltaLogError(f"{self.table}: commit {version} is not whole yet") from exc
            live = dict(self._live)
            for action in actions:
                if "remove" in action:
                    live.pop(action["remove"]["path"], None)
            for action in actions:
                if "add" in action:
                    live[action["add"]["path"]] = self._rows_of(action["add"], version)
            if self.on_data is not None:
                for action in actions:
                    if "add" in action and action["add"].get("dataChange", True):
                        self.on_data(self.table / unquote(action["add"]["path"]))
            stamp = [a["commitInfo"].get("timestamp", 0) for a in actions if "commitInfo" in a]
            self._live, self.version = live, version
            self.committed_ms = stamp[0] if stamp else self.committed_ms

    def _rows_of(self, add: Action, version: int) -> int:
        stats = json.loads(add.get("stats") or "{}")
        if "numRecords" not in stats:
            raise DeltaLogError(f"{self.table}: commit {version} has a file without its row count")
        deleted = (add.get("deletionVector") or {}).get("cardinality", 0)
        return int(stats["numRecords"]) - int(deleted)


def read_rows(file: Path, columns: list[str]) -> list[dict[str, Any]]:
    """Some columns of one data file; a column that an older file does not have is None."""
    there = set(pq.read_schema(file).names)
    data = pq.read_table(file, columns=[c for c in columns if c in there],
                         partitioning=None).to_pylist()
    return [{c: r.get(c) for c in columns} for r in data]
