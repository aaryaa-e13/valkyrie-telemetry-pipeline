"""The exporter's login in Postgres (Phase 8, D8.1): it reads marts and ops, and writes nowhere.

The server refuses a write twice: the login has no right to it, and its sessions are read-only. A
session can switch the second one off, so every planted write below does that first.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg import sql

from monitoring import service
from monitoring.exporter.sources import GoldRuns, SourceError, Warehouse
from tests.warehouse.conftest import scratch_database
from tests.warehouse.lakes import lake_at
from tests.warehouse.pipelines import pipeline, query, status
from warehouse.config import WarehouseConfig


@pytest.fixture(scope="module")
def released(tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[dict[str, Any], Path]]:
    """Cut 2 of the fixture lake, released; and that lake."""
    tmp = tmp_path_factory.mktemp("released")
    with scratch_database() as db:
        lake = lake_at(2, tmp)
        assert pipeline(db, lake, tmp).code == 0
        yield db, lake


@pytest.fixture(scope="module")
def login(released: tuple[dict[str, Any], Path]) -> Iterator[dict[str, Any]]:
    """Connection arguments of a login like the exporter's, under a name of its own."""
    db, _ = released
    name = f"monitor_test_{os.getpid()}"
    with psycopg.connect(**db, autocommit=True) as owner:
        for secret in ("first", "second"):                       # the second start changes nothing
            service.prepare_login(owner, secret, name)
    yield {**db, "user": name, "password": "second"}
    with psycopg.connect(**WarehouseConfig.load().connect_args("postgres"), autocommit=True) as c:
        c.execute(sql.SQL("drop role if exists {}").format(sql.Identifier(name)))


def numbers(source: Warehouse) -> dict[str, float]:
    return {s.name.removeprefix("valkyrie_") + "".join(f"/{v}" for v in s.labels.values()): s.value
            for m in source.collect() for s in m.samples if not s.name.endswith("_created")}


def test_its_numbers_are_those_of_the_warehouse(released: tuple[dict[str, Any], Path],
                                                login: dict[str, Any]) -> None:
    db, lake = released
    gold = GoldRuns(lake)
    list(gold.collect())
    got = numbers(Warehouse(login, gold))
    load, is_released, _ = status(db)
    want = query(db, "select (select count(*) from marts.player_flags where flagged) as flagged, "
                     "(select count(*) from ops.flag_changes) as changes, "
                     "(select max(gold_run_id) from ops.releases) as run")[0]
    assert (got["warehouse_up"], got["warehouse_released"], got["warehouse_load_id"]) == (
        1, is_released, load)
    assert got["gold_run_id/released"] == want["run"] == max(gold.finished)
    assert got["warehouse_flagged_players"] == want["flagged"]
    assert got["warehouse_flag_changes_total"] == want["changes"]
    assert got["warehouse_unreleased_seconds"] == 0 and got["build_seconds/1"] > 0


def test_a_build_in_progress_is_not_released(released: tuple[dict[str, Any], Path],
                                             login: dict[str, Any]) -> None:
    db, lake = released
    with scratch_database(db["dbname"]) as copy:
        with psycopg.connect(**copy, autocommit=True) as owner:
            owner.execute("insert into ops.builds (load_id, started_at) "
                          "values (1, now() - interval '10 minutes')")
        got = numbers(Warehouse({**login, "dbname": copy["dbname"]}, GoldRuns(lake)))
    assert got["warehouse_released"] == 0
    assert 595 < got["warehouse_unreleased_seconds"] < 660


@pytest.mark.parametrize("statement", [
    "insert into ops.builds (load_id) values (1)",
    "update ops.releases set gold_run_id = 0",
    "delete from ops.flag_changes",
    "update marts.player_flags set flagged = true",
    "truncate marts.fct_player_match",
    "drop table marts.dim_patch",
    "create table marts.x (n int)", "create table ops.x (n int)", "create table public.x (n int)",
    "create temporary table x (n int)", "create schema x",
    "select * from raw.events", "select * from raw.loads", "select * from staging.stg_events",
    "set role valkyrie", "alter role current_user superuser"])
def test_a_planted_write_is_refused(statement: str, login: dict[str, Any]) -> None:
    with psycopg.connect(**login, autocommit=True) as c:
        assert c.execute("show default_transaction_read_only").fetchone() == ("on",)
        c.execute("set default_transaction_read_only = off")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            c.execute(statement)                                      # type: ignore[arg-type]


def test_it_may_have_three_connections_and_no_more(login: dict[str, Any]) -> None:
    """Postgres has 40 for all: a broken exporter must not take them from the DAG."""
    with (psycopg.connect(**login), psycopg.connect(**login), psycopg.connect(**login),
          pytest.raises(psycopg.OperationalError, match="too many connections")):
        psycopg.connect(**login)


def test_a_wrong_password_is_named_and_shows_no_secret(login: dict[str, Any],
                                                       tmp_path: Path) -> None:
    source = Warehouse({**login, "password": "wrong-pw"}, GoldRuns(tmp_path)).collect()
    assert next(iter(source)).samples[0].value == 0
    with pytest.raises(SourceError) as error:
        next(iter(source))
    assert "password authentication failed" in str(error.value)
    assert "wrong-pw" not in str(error.value)


def test_before_the_first_load_it_says_what_to_do(db: dict[str, Any],
                                                  monkeypatch: pytest.MonkeyPatch) -> None:
    """`reader` belongs to the server, so on this one it is there: the question is changed."""
    class NoReader:
        def execute(self, question: str, args: Any = None) -> NoReader:
            assert "reader" in question
            return self

        def fetchone(self) -> None:
            return None
    with pytest.raises(service.Refused, match="make warehouse"):
        service.prepare_login(NoReader(), "x")                         # type: ignore[arg-type]
