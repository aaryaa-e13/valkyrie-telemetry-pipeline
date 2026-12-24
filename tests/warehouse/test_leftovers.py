"""Scratch databases of a killed test run: the next run drops them, and nothing else (D6b.1b)."""

from __future__ import annotations

import signal
import subprocess
import sys
from collections.abc import Iterator

import psycopg
import pytest

from tests.warehouse.conftest import drop_leftovers, scratch_database
from warehouse.config import WarehouseConfig
from warehouse.dbt_run import ROOT

HOLDS_ONE = """
import sys
from tests.warehouse.conftest import scratch_database
with scratch_database() as db:
    print(db["dbname"], flush=True)
    sys.stdin.readline()
"""


@pytest.fixture
def admin() -> Iterator[psycopg.Connection]:
    with psycopg.connect(**WarehouseConfig.load().connect_args("postgres"), autocommit=True) as c:
        yield c


def databases(admin: psycopg.Connection) -> set[str]:
    return {r[0] for r in admin.execute("select datname from pg_database")}


def test_a_killed_runs_database_goes_and_a_living_ones_stays(admin: psycopg.Connection) -> None:
    run = subprocess.Popen([sys.executable, "-c", HOLDS_ONE], cwd=ROOT, text=True,
                           stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    assert run.stdout
    theirs = run.stdout.readline().strip()
    with scratch_database() as ours:
        drop_leftovers()
        assert {theirs, ours["dbname"]} <= databases(admin)             # both processes live
        run.kill()
        assert run.wait(10) == -signal.SIGKILL
        drop_leftovers()
        now = databases(admin)
        assert theirs not in now and {ours["dbname"], "valkyrie", "postgres"} <= now
    assert ours["dbname"] not in databases(admin)


def test_another_kind_of_name_stays(admin: psycopg.Connection) -> None:
    """No process can have the number 4194305 or more on Linux, so its owner is surely gone."""
    name = "wh_test_4194305_notes"
    admin.execute(f"create database {name}")
    try:
        drop_leftovers()
        assert name in databases(admin)
    finally:
        admin.execute(f"drop database {name}")
