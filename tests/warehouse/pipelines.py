"""`make warehouse` on the fixture lake, in a scratch database (D6.4)."""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

import psycopg

from tests.warehouse.builds import SEEDS, project_with
from tests.warehouse.checks import rows
from tests.warehouse.lakes import FIXTURE
from warehouse.pipeline import STEPS, run_steps

REBUILD = ("rebuild", *STEPS[1:])
# pg_locks shows the whole server; other tests have locks too, in their own databases.
OUR_ADVISORY_LOCKS = "select * from pg_locks where locktype = 'advisory' and database = " \
                     "(select oid from pg_database where datname = current_database())"


class Result:
    """The exit code, and what each step's line said."""

    def __init__(self, code: int, lines: list[str]) -> None:
        self.code = code
        self.steps = {x.split(" ", 1)[0].lower(): json.loads(x.split(" ", 1)[1]) for x in lines}

    @property
    def last(self) -> dict[str, Any]:
        return dict(list(self.steps.values())[-1])

    def __repr__(self) -> str:
        return f"exit {self.code}: {self.steps}"


def pipeline(db: dict[str, Any], lake: Path, tmp: Path, *names: str, load_id: int | None = None,
             seeds: Path = SEEDS, **options: Any) -> Result:
    lines: list[str] = []
    out = tmp / "dbt"
    code = run_steps(db, lake, names or STEPS, load_id, lines.append,
                     project=project_with(seeds, out / "project"), output=out, **options)
    return Result(code, lines)


def query(db: dict[str, Any], sql: str) -> list[dict[str, Any]]:
    with psycopg.connect(**db, autocommit=True, options="-c timezone=UTC") as conn:
        return rows(conn, sql)


def execute(db: dict[str, Any], sql: str) -> int:
    with psycopg.connect(**db, autocommit=True) as conn:
        return conn.execute(sql).rowcount                          # type: ignore[arg-type]


def status(db: dict[str, Any]) -> tuple[int, bool, int]:
    s = query(db, "select * from ops.status")[0]
    return s["load_id"], s["released"], s["newest_load"]


def later_gold_run(lake: Path) -> None:
    """Gold run 3 finishes: its commits in gold/_runs, as in the fixture."""
    for v in (5, 6):
        name = f"gold/_runs/_delta_log/{v:020d}.json"
        shutil.copyfile(FIXTURE / name, lake / name)


def without_load_ids(tables: dict[str, list[dict[str, Any]]]) -> dict[str, list[dict[str, Any]]]:
    return {t: [{k: v for k, v in r.items() if k != "built_load_id"} for r in data]
            for t, data in tables.items()}


