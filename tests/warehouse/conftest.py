"""Scratch databases for the warehouse tests: one per test, dropped afterwards (D6.1).

They need a running Postgres (`make test-warehouse` starts it). Without one the tests FAIL; they
are never skipped, because a skipped gate looks like a green one. The warehouse's own database is
never touched.
"""

from __future__ import annotations

import os
import secrets
from collections.abc import Iterator
from typing import Any

import psycopg
import pytest

from warehouse.config import WarehouseConfig


@pytest.fixture
def db() -> Iterator[dict[str, Any]]:
    """Connection arguments of a new, empty database."""
    cfg = WarehouseConfig.load()
    name = f"wh_test_{os.getpid()}_{secrets.token_hex(4)}"
    with psycopg.connect(**cfg.connect_args("postgres"), autocommit=True) as admin:
        admin.execute(f"create database {name}")                   # type: ignore[arg-type]
        # A test that waits for a lock, or for ever, ends with an error instead of hanging.
        admin.execute(f"alter database {name} set lock_timeout = '20s'")       # type: ignore
        admin.execute(f"alter database {name} set statement_timeout = '60s'")  # type: ignore
        try:
            yield cfg.connect_args(name)
        finally:
            admin.execute(f"drop database {name} with (force)")    # type: ignore[arg-type]


@pytest.fixture
def conn(db: dict[str, Any]) -> Iterator[psycopg.Connection[Any]]:
    """An autocommit connection to the scratch database, in UTC."""
    with psycopg.connect(**db, autocommit=True, options="-c timezone=UTC") as c:
        yield c
