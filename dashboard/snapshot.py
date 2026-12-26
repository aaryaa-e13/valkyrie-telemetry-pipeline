"""One release as Parquet files, for a dashboard without Postgres (Phase 9).

    make dashboard-snapshot                     writes dashboard/snapshot/
    make dashboard DASHBOARD_SOURCE=snapshot    shows it

A snapshot may become public one day. So it takes only the simulator's matches, by three signs that
must all hold: match ids are UUIDs, player ids are p_ and six digits, and every champion is in the
simulator's own list. One sign is not enough: a translated real match (DR.2) has players
p_000001 to p_000010. Anything else is refused as a whole, when writing and again when reading.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import re
import shutil
import sys
import tempfile
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from dashboard.source import Source, SourceError, flag_limit, open_source
from dashboard.tables import TABLES, Answer, Release
from simulator.catalog import CHAMPIONS

FOLDER = Path(__file__).resolve().parent / "snapshot"
MANIFEST, FORMAT = "manifest.json", 1
AGAIN = "Write it again with make dashboard-snapshot."
UUID = re.compile(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")
PLAYER = re.compile(r"p_[0-9]{6}")
SIGNS: dict[str, Callable[[str], bool]] = {
    "match_id": lambda v: UUID.fullmatch(v) is not None,
    "player_id": lambda v: PLAYER.fullmatch(v) is not None,
    "champion_id": lambda v: v in CHAMPIONS}


class NotOurs(SourceError):
    """Something in the tables is not the simulator's."""


def only_the_simulators(tables: dict[str, pa.Table]) -> None:
    """Refuses with counts. Never with a value: it could be a real player's."""
    found = []
    for name, table in tables.items():
        for column, good in SIGNS.items():
            if column in table.column_names:
                bad = sum(v is not None and not good(v) for v in table.column(column).to_pylist())
                if bad:
                    found.append(f"{bad} of {table.num_rows} rows of {name} have a {column} that "
                                 "the simulator does not make")
    if not tables["marts.fct_match"].num_rows:
        found.append("there are no matches")
    if found:
        raise NotOurs("No snapshot: " + "; ".join(found) + ".")


def write(source: Source, folder: Path = FOLDER, example: bool = False) -> dict[str, Any]:
    """The newest release, or nothing: never numbers that a running build has made old.
    `example`: generated matches that Spark has never seen; the pages then say so."""
    answer = source.read()
    if answer.note:
        raise SourceError(f"No snapshot: {answer.note}")
    only_the_simulators(answer.tables)
    r = answer.release
    if not r.equal:
        raise SourceError("No snapshot: the newest comparison with Spark's gold found differences.")
    version, limit = flag_limit()
    manifest: dict[str, Any] = {
        "format": FORMAT, "example": example,
        "written_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "release": {"build_id": r.build_id, "load_id": r.load_id, "gold_run_id": r.gold_run_id,
                    "released_at": r.released_at.isoformat(), "equal": r.equal},
        "flag_rule": {"version": version, "limit": limit}, "tables": {}}
    folder.parent.mkdir(parents=True, exist_ok=True)
    new = Path(tempfile.mkdtemp(prefix=f".{folder.name}-", dir=folder.parent))
    try:
        new.chmod(0o755)
        for name, table in answer.tables.items():
            file = f"{name.partition('.')[2]}.parquet"
            keys = [(c, "ascending") for c in table.column_names
                    if table.schema.field(c).type != pa.list_(pa.string())]
            pq.write_table(table.sort_by(keys), new / file)       # the same rows, the same bytes
            manifest["tables"][name] = {
                "file": file, "rows": table.num_rows,
                "sha256": hashlib.sha256((new / file).read_bytes()).hexdigest()}
        (new / MANIFEST).write_text(json.dumps(manifest, indent=1) + "\n", encoding="utf-8")
        old = new.with_name(new.name + "-old")
        if folder.exists():
            folder.rename(old)
        new.rename(folder)
        shutil.rmtree(old, ignore_errors=True)
    finally:
        shutil.rmtree(new, ignore_errors=True)
    return manifest


class SnapshotSource:
    """Reads the folder once, and again only when its manifest is another one."""

    def __init__(self, folder: Path = FOLDER) -> None:
        self.folder = folder
        self.seen = b""
        self.answer: Answer | None = None
        self.limit: tuple[int, float] | None = None
        self.example = False

    def read(self) -> Answer:
        try:
            text = (self.folder / MANIFEST).read_bytes()
        except OSError:
            raise SourceError("There is no snapshot yet: run make dashboard-snapshot.") from None
        if self.answer is None or text != self.seen:
            self.answer, self.limit = self.load(text)
            self.seen = text
        return self.answer

    def load(self, text: bytes) -> tuple[Answer, tuple[int, float]]:
        try:
            m = json.loads(text)
            if m["format"] != FORMAT or set(m["tables"]) != set(TABLES):
                raise ValueError("another format")
            r = m["release"]
            release = Release(int(r["build_id"]), int(r["load_id"]), int(r["gold_run_id"]),
                              datetime.fromisoformat(r["released_at"]), r["equal"] is True)
            limit = int(m["flag_rule"]["version"]), float(m["flag_rule"]["limit"])
            self.example = m["example"] is not False
            tables = {name: self.table(name, m["tables"][name]) for name in TABLES}
        except (KeyError, TypeError, ValueError, OSError, pa.ArrowException) as exc:
            raise SourceError(f"The snapshot is not whole ({type(exc).__name__}). {AGAIN}"
                              ) from None
        only_the_simulators(tables)
        return Answer(release, tables), limit

    def table(self, name: str, said: dict[str, Any]) -> pa.Table:
        """The file's name comes from our list and not from the manifest."""
        data = (self.folder / f"{name.partition('.')[2]}.parquet").read_bytes()
        if hashlib.sha256(data).hexdigest() != said["sha256"]:
            raise ValueError("another checksum")
        table = pq.read_table(io.BytesIO(data))
        if table.num_rows != said["rows"] or not table.schema.equals(pa.schema(TABLES[name])):
            raise ValueError("other rows or columns")
        return table


def main() -> int:
    try:
        m = write(open_source({**os.environ, "DASHBOARD_SOURCE": "postgres"}))
    except SourceError as exc:
        print(exc, file=sys.stderr)
        return 2
    print(f"{FOLDER}: build {m['release']['build_id']}, load {m['release']['load_id']}, "
          + ", ".join(f"{t['rows']} rows in {t['file']}" for t in m["tables"].values()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
