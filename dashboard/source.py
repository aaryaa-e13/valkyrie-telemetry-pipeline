"""Where the numbers come from: the live warehouse (postgres.py) or a saved release (snapshot.py).

No database driver is imported here. Only who asks for Postgres gets one."""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Protocol

from dashboard.tables import Answer
from warehouse.dbt_run import PROJECT


class SourceError(RuntimeError):
    """There is nothing to show. The text says why and what to do, and holds no secret."""


class NotReleased(SourceError):
    """The marts are being built, or were not released: the next try can be better."""


class Away(SourceError):
    """Postgres does not let us in."""


class Source(Protocol):
    def read(self) -> Answer: ...


def flag_limit(project: Path = PROJECT / "dbt_project.yml") -> tuple[int, float]:
    """(version of the rule, its limit), from dbt's own settings. The tables hold only the version:
    a limit counts for the rows that have the same one."""
    found = {}
    for line in project.read_text(encoding="utf-8").splitlines():
        name, _, value = line.partition("#")[0].strip().partition(":")
        if name in ("flag_limit", "flag_rule_version"):
            found[name] = float(value)
    return int(found["flag_rule_version"]), found["flag_limit"]


def open_source(env: Mapping[str, str] | None = None) -> Source:
    """DASHBOARD_SOURCE: `postgres` (default) or `snapshot`."""
    values = os.environ if env is None else env
    kind = values.get("DASHBOARD_SOURCE") or "postgres"
    if kind == "snapshot":
        from dashboard.snapshot import FOLDER, SnapshotSource
        return SnapshotSource(Path(values.get("DASHBOARD_SNAPSHOT") or FOLDER))
    if kind != "postgres":
        raise SourceError(f"DASHBOARD_SOURCE is {json.dumps(kind)}: it can be postgres or snapshot")
    from dashboard.postgres import open_postgres
    return open_postgres(values)
