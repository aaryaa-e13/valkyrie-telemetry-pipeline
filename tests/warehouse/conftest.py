"""Scratch databases for the warehouse tests: one per test, dropped afterwards (D6.1).

They need a running Postgres (`make test-warehouse` starts it). Without one the tests FAIL; they
are never skipped, because a skipped gate looks like a green one. The warehouse's own database is
never touched.

A test run that is killed cannot drop its databases. The name says which process made one, so the
next run drops those whose process is gone (D6b.1b).
"""

from __future__ import annotations

import os
import re
import secrets
from collections.abc import Iterator
from contextlib import contextmanager
from functools import cache
from typing import Any

import psycopg
import pytest

from warehouse.config import WarehouseConfig


def _gone(pid: int) -> bool:
    try:
        os.kill(pid, 0)                                            # signal 0: only asks
    except ProcessLookupError:
        return True
    except PermissionError:
        pass                                                       # somebody else's process
    return False


def drop_leftovers() -> list[str]:
    """Drop the scratch databases of dead processes; their names. Other tests may run now: the
    databases of living processes stay, and so does everything with another kind of name."""
    with psycopg.connect(**WarehouseConfig.load().connect_args("postgres"),
                         autocommit=True) as conn:
        names = [str(r[0]) for r in conn.execute("select datname from pg_database order by 1")]
        dead = [n for n in names
                if (m := re.fullmatch(r"wh_test_(\d+)_[0-9a-f]{8}", n)) and _gone(int(m[1]))]
        for name in dead:                      # "if exists": another test run may be doing the same
            conn.execute(f"drop database if exists {name} with (force)")   # type: ignore[arg-type]
    return dead


@cache
def _leftovers_dropped_once() -> None:
    drop_leftovers()


@contextmanager
def scratch_database(template: str | None = None) -> Iterator[dict[str, Any]]:
    """Connection arguments of a new database: empty, or a copy of `template`."""
    cfg = WarehouseConfig.load()
    _leftovers_dropped_once()
    name = f"wh_test_{os.getpid()}_{secrets.token_hex(4)}"
    source = f" template {template}" if template else ""

    def admin(*statements: str) -> None:
        # Not kept open while the test runs: Postgres allows 40 connections for all of them.
        with psycopg.connect(**cfg.connect_args("postgres"), autocommit=True) as conn:
            for statement in statements:
                conn.execute(statement)                            # type: ignore[arg-type]

    admin(f"create database {name}{source}")
    try:
        # A test that waits for a lock, or for ever, ends with an error instead of hanging.
        admin(f"alter database {name} set lock_timeout = '20s'",
              f"alter database {name} set statement_timeout = '60s'")
        yield cfg.connect_args(name)
    finally:
        admin(f"drop database {name} with (force)")


@pytest.fixture
def db() -> Iterator[dict[str, Any]]:
    """Connection arguments of a new, empty database."""
    with scratch_database() as args:
        yield args


@pytest.fixture
def conn(db: dict[str, Any]) -> Iterator[psycopg.Connection[Any]]:
    """An autocommit connection to the scratch database, in UTC."""
    with psycopg.connect(**db, autocommit=True, options="-c timezone=UTC") as c:
        yield c
