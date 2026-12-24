"""Scratch databases for the warehouse tests: one per test, dropped afterwards (D6.1).

They need a running Postgres (`make test-warehouse` starts it). Without one the tests FAIL; they
are never skipped, because a skipped gate looks like a green one. The warehouse's own database is
never touched.
"""

from __future__ import annotations

import os
import secrets
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import psycopg
import pytest

from warehouse.config import WarehouseConfig


@contextmanager
def scratch_database(template: str | None = None) -> Iterator[dict[str, Any]]:
    """Connection arguments of a new database: empty, or a copy of `template`."""
    cfg = WarehouseConfig.load()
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
