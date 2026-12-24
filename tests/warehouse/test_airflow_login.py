"""Airflow's own login and database in our Postgres (Phase 7, D7.1): made once, and it reads nothing
of the warehouse."""

from __future__ import annotations

import os
from collections.abc import Iterator
from typing import Any

import psycopg
import pytest
from psycopg import sql

from airflow import service
from warehouse.config import WarehouseConfig
from warehouse.loader.load import prepare_database


@pytest.fixture
def login(monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    name = f"airflow_test_{os.getpid()}"
    monkeypatch.setenv("VALKYRIE_AIRFLOW_DB", name)
    yield name
    with psycopg.connect(**WarehouseConfig.load().connect_args("postgres"), autocommit=True) as c:
        for kind in ("database", "role"):
            c.execute(sql.SQL(f"drop {kind} if exists {{}}").format(sql.Identifier(name)))


def test_the_second_start_finds_the_login_and_the_database(login: str) -> None:
    cfg = WarehouseConfig.load()
    for password in ("first", "second"):                   # a new folder makes a new password
        service.prepare_database(cfg, password)
        with psycopg.connect(**{**cfg.connect_args(login), "user": login, "password": password},
                             autocommit=True) as c:
            c.execute("create table if not exists mine (n int)")
            c.execute("insert into mine values (1)")
            assert c.execute("select count(*) from mine").fetchone() == (
                {"first": 1, "second": 2}[password],)


@pytest.mark.parametrize("statement", [
    "select * from raw.events", "select * from marts.nothing", "select * from ops.builds",
    "create table public.x (n int)", "create schema x"])
def test_it_can_do_nothing_in_the_warehouse(statement: str, login: str, db: dict[str, Any]) -> None:
    with psycopg.connect(**db, autocommit=True) as owner:
        prepare_database(owner)
    service.prepare_database(WarehouseConfig.load(), "pw")
    with psycopg.connect(**{**db, "user": login, "password": "pw"}, autocommit=True) as c, \
            pytest.raises(psycopg.errors.InsufficientPrivilege):
        c.execute(statement)                                          # type: ignore[arg-type]
