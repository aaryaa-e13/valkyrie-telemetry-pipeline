"""The live warehouse as a source, and the one rule for reading it (Phase 9).

The only module of the dashboard, with login.py, that knows Postgres: a page that shows a snapshot
never imports a database driver.

dbt replaces the marts in place while the dashboard reads them. Two ways to read look right and
are wrong:

- psycopg opens a transaction with the first SELECT and keeps it open. dbt then waits for the
  table, and the pipeline fails after 15 s. So: autocommit, and one short connection per read.
- One REPEATABLE READ transaction per page does not give one state of the marts. A table that dbt
  replaced after the transaction began shows 0 rows, without an error, and ops.status in it still
  says "released".

The rule: read ops.status, then the tables, then ops.status again. The numbers count only if both
say the same build, released. If not: once more after a second, then the last good numbers, with
the time of their release and the reason.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Mapping
from typing import Any, NamedTuple

import psycopg
import pyarrow as pa

from dashboard import login
from dashboard.source import Away, NotReleased, SourceError
from dashboard.tables import TABLES, Answer, Release, as_table
from warehouse.config import ConfigError, WarehouseConfig

RETRY_S = 1.0
STUCK_S = 600                      # a build takes about 15 s: after this time it is not "running"
STATUS = """
select s.build_id, s.load_id, s.released, s.gold_run_id, s.released_at, s.last_release_at,
    coalesce(b.equal, false) as equal, b.compared_at is not null as compared,
    extract(epoch from clock_timestamp() - b.started_at)::float as age_s
from ops.status as s
inner join ops.builds as b on s.build_id = b.build_id
"""


class Status(NamedTuple):
    build_id: int
    load_id: int
    released: bool
    gold_run_id: int | None
    released_at: Any
    last_release_at: Any
    equal: bool
    compared: bool
    age_s: float


def not_released(s: Status) -> NotReleased:
    """Why the newest build does not count."""
    if s.last_release_at is None and s.age_s >= STUCK_S:
        return NotReleased("Nothing was ever released in this warehouse: run make warehouse.")
    if s.compared and not s.equal:
        return NotReleased(f"Build {s.build_id} differs from Spark's gold, so it was not released. "
                           "make warehouse shows the differences.")
    if s.age_s >= STUCK_S:
        return NotReleased(f"Build {s.build_id} started {s.age_s / 60:.0f} minutes ago and was "
                           "never released: it failed or was stopped. Run make warehouse again.")
    return NotReleased("A new build is running.")


class PostgresSource:
    """The live warehouse. All pages and visitors share one of these, and it reads the tables once
    per release: after that a page only asks whether the release is still the same."""

    def __init__(self, connect_args: Mapping[str, Any], retry_s: float = RETRY_S,
                 after_step: Callable[[str], None] = lambda _name: None) -> None:
        self.connect_args = {**connect_args, "connect_timeout": 3}
        self.retry_s = retry_s
        self.after_step = after_step                                   # only tests set it
        self.last: Answer | None = None
        self.lock = threading.Lock()

    def read(self) -> Answer:
        with self.lock:
            try:
                try:
                    self.last = self.once()
                except NotReleased:
                    time.sleep(self.retry_s)
                    self.last = self.once()
            except SourceError as exc:
                if self.last is None:
                    raise
                return self.last.with_note(str(exc))
            return self.last

    def once(self) -> Answer:
        """One try at the rule."""
        try:
            with psycopg.connect(**self.connect_args, application_name="dashboard",
                                 autocommit=True, options="-c timezone=UTC") as conn:
                return self.by_the_rule(conn)
        except psycopg.OperationalError as exc:
            raise self.away(exc) from None              # the original names host, port and user
        except (psycopg.Error, pa.ArrowException) as exc:
            raise Away(f"The warehouse cannot be read ({type(exc).__name__}). Start the dashboard "
                       "with make dashboard: that gives its login the right to read.") from None

    def by_the_rule(self, conn: psycopg.Connection[Any]) -> Answer:
        before = self.status(conn)
        if not before.released:
            raise not_released(before)
        release = Release(before.build_id, before.load_id, int(before.gold_run_id or 0),
                          before.released_at, before.equal)
        if self.last is not None and self.last.release == release:
            return self.last
        self.after_step("status")
        try:
            tables = {}
            for name, columns in TABLES.items():
                sql = f"select {', '.join(columns)} from {name}"
                tables[name] = as_table(name, conn.execute(sql).fetchall())  # type: ignore[arg-type]
                self.after_step(name)
        except psycopg.Error as exc:
            if conn.broken:
                raise
            now = self.status(conn)
            if not self.same(before, now):
                raise self.changed(now) from None
            if isinstance(exc, psycopg.errors.LockNotAvailable):
                raise NotReleased("A new build is running.") from None
            raise NotReleased(f"Build {before.build_id} is released, but one of its tables cannot "
                              f"be read ({type(exc).__name__}). Run make warehouse.") from None
        after = self.status(conn)
        if not self.same(before, after):
            raise self.changed(after)
        return Answer(release, tables)

    def status(self, conn: psycopg.Connection[Any]) -> Status:
        try:
            row = conn.execute(STATUS).fetchone()
        except psycopg.errors.LockNotAvailable:                      # a rebuild replaces the view
            raise NotReleased("A new build is running.") from None
        except (psycopg.errors.UndefinedTable, psycopg.errors.InvalidSchemaName):
            raise SourceError("The warehouse was never loaded: run make warehouse.") from None
        if row is None:
            raise SourceError("Nothing was ever released in this warehouse: run make warehouse.")
        return Status(*row)

    @staticmethod
    def same(a: Status, b: Status) -> bool:
        return a.released and b.released and a.build_id == b.build_id

    @staticmethod
    def changed(now: Status) -> NotReleased:
        """Another build was released while we read: the next try reads that one."""
        return NotReleased("A new build is running.") if now.released else not_released(now)

    @staticmethod
    def away(exc: psycopg.OperationalError) -> Away:
        text = str(exc)
        if "password authentication failed" in text or "does not exist" in text:
            return Away("Postgres refuses the dashboard's login. Start it with make dashboard: "
                        "that makes the login again.")
        if "too many connections" in text:
            return Away("The dashboard has all of its connections in use. Try again in a moment.")
        return Away("Postgres does not answer: run make warehouse-up.")


def open_postgres(env: Mapping[str, str]) -> PostgresSource:
    """Never with the owner's password: the dashboard's process does not even read it."""
    try:
        cfg = WarehouseConfig.load({**env, "WAREHOUSE_USER": login.name(env),
                                    "WAREHOUSE_PASSWORD": login.password()})
    except (ConfigError, ValueError) as exc:
        raise SourceError(str(exc)) from None
    return PostgresSource(cfg.connect_args())
