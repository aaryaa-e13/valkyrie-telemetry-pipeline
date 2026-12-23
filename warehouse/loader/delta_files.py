"""Which files of a Delta table hold the rows that a load must copy (D6.1).

Our own small Delta reader: the JSON commits only, standard library, no JVM. Silver, late and
gold/_runs only ever get rows added, so few kinds of commit exist. Whatever this module does not
know, it refuses, instead of guessing.

"New files" is not enough. OPTIMIZE packs old rows into new files (`dataChange` = false). A load
that took every added file would bring those rows twice.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import unquote

from common import delta_log
from warehouse.loader.errors import Refused

Commits = Sequence[tuple[int, list[dict[str, Any]]]]
KNOWN_PROTOCOL = {"minReaderVersion": 1, "minWriterVersion": 2}      # every table of ours
KNOWN_ACTIONS = {"commitInfo", "protocol", "metaData", "txn", "add", "remove"}
REBUILD = "Load everything again into an empty warehouse (make warehouse-rebuild)."


@dataclass(frozen=True)
class DataFile:
    path: Path
    rows: int                                 # as its commit says


@dataclass(frozen=True)
class TableCut:
    """The files to load from one table, up to one version."""

    table_id: str
    version: int
    files: tuple[DataFile, ...]
    columns: tuple[str, ...]                  # every column of the table at that version

    @property
    def rows(self) -> int:
        return sum(f.rows for f in self.files)


def delta_type(field: Mapping[str, Any]) -> str:
    kind = field["type"]
    if isinstance(kind, dict) and kind.get("type") == "array":
        return f"array<{kind['elementType']}>"
    return str(kind if isinstance(kind, str) else kind.get("type"))


def check_actions(table: Path, commits: Commits, append_only: bool = True) -> None:
    """Refuses every commit that this reader does not understand."""
    for version, actions in commits:
        where = f"{table} version {version}"
        for action in actions:
            (kind, body), *_ = action.items()
            if kind not in KNOWN_ACTIONS:
                raise Refused(f"{where}: unknown action {kind!r}")
            if kind == "protocol" and body != KNOWN_PROTOCOL:
                raise Refused(f"{where}: unknown protocol {body} (known: {KNOWN_PROTOCOL})")
            if append_only and kind == "remove" and body.get("dataChange", True):
                raise Refused(f"{where}: removes rows ({body.get('path')}); the table must only "
                              "grow")
            if kind == "add" and body.get("deletionVector"):
                raise Refused(f"{where}: a deletion vector on {body['path']}: rows were deleted")


def check_columns(table: Path, commits: Commits, wanted: Mapping[str, str]
                  ) -> tuple[str, tuple[str, ...]]:
    """(table id, its columns). Refuses a changed id, or a wanted column that is missing, has
    another type or is a partition column (its values are then not in the files)."""
    metas = [(v, a["metaData"]) for v, acts in commits for a in acts if "metaData" in a]
    if not metas:
        raise Refused(f"{table}: no metaData in the log")
    ids = {m["id"] for _, m in metas}
    if len(ids) != 1:
        raise Refused(f"{table}: the table id changes inside the log: {sorted(ids)}")
    meta = metas[-1][1]
    have = {f["name"]: delta_type(f) for f in json.loads(meta["schemaString"])["fields"]}
    for name, kind in wanted.items():
        if have.get(name) != kind:
            raise Refused(f"{table}: column {name} is {have.get(name, 'missing')}, not {kind}")
        if name in meta["partitionColumns"]:
            raise Refused(f"{table}: column {name} is a partition column")
    return ids.pop(), tuple(have)


def files_to_load(commits: Commits, since: int | None) -> list[dict[str, Any]]:
    """The `add` actions to load. First load: the files that are live at the cut, whoever wrote
    them. Later: files added since then, but only those with new rows."""
    if since is None:
        return delta_log.live_adds(list(commits))
    return [a["add"] for v, actions in commits if v > since for a in actions
            if "add" in a and a["add"].get("dataChange", True)]


def row_count(table: Path, add: Mapping[str, Any]) -> int:
    stats = json.loads(add["stats"]) if add.get("stats") else {}
    if "numRecords" not in stats:
        raise Refused(f"{table}: {add['path']} has no numRecords, so its rows cannot be checked")
    return int(stats["numRecords"])


def data_file(table: Path, add: Mapping[str, Any]) -> DataFile:
    path = table / unquote(add["path"])
    if not path.is_file():
        raise Refused(f"{path} is gone, but a commit names it: an OPTIMIZE and a VACUUM ran since "
                      f"the last load? {REBUILD}")
    size = path.stat().st_size
    if size != int(add["size"]):
        raise Refused(f"{path} has {size} bytes, its commit says {add['size']}")
    return DataFile(path, row_count(table, add))


def commits_until(table: Path, until: int, append_only: bool = True
                  ) -> list[tuple[int, list[dict[str, Any]]]]:
    """The table's commits up to one version, all of them of a kind that we know."""
    try:
        commits = delta_log.read_commits(table)
    except (delta_log.DeltaLogError, FileNotFoundError) as exc:
        raise Refused(f"{table}: the log cannot be read in full: {exc}") from exc
    if commits[-1][0] < until:
        raise Refused(f"{table}: version {until} is asked for, but the log ends at version "
                      f"{commits[-1][0]}")
    commits = [c for c in commits if c[0] <= until]
    check_actions(table, commits, append_only)
    return commits


def table_id_at(table: Path, until: int, columns: Mapping[str, str]) -> str:
    """Another id than at the last load means another table: the lake was rebuilt."""
    return check_columns(table, commits_until(table, until), columns)[0]


def list_files(table: Path, since: int | None, until: int, columns: Mapping[str, str]
               ) -> TableCut:
    """The files to load to get from version `since` (None: from nothing) to version `until`."""
    commits = commits_until(table, until)
    table_id, names = check_columns(table, commits, columns)
    adds = files_to_load(commits, since)
    paths = [a["path"] for a in adds]
    if twice := sorted({p for p in paths if paths.count(p) > 1}):
        raise Refused(f"{table}: added twice: {twice}")
    return TableCut(table_id, until, tuple(data_file(table, a) for a in adds), names)
