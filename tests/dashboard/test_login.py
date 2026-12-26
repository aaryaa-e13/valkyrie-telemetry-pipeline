"""The dashboard's login: it reads marts and ops, writes nowhere, and never waits for long."""

from __future__ import annotations

import time

import psycopg
import pytest

from dashboard import login
from tests.dashboard.conftest import Args

WRITES = (
    "insert into ops.builds (load_id) values (1)", "update ops.releases set gold_run_id = 0",
    "delete from ops.flag_changes", "update marts.player_flags set flagged = true",
    "truncate marts.fct_player_match", "drop table marts.dim_patch",
    "create table marts.x (n int)", "create table public.x (n int)",
    "create temporary table x (n int)", "create schema x", "select * from raw.events",
    "select * from staging.stg_events", "set role valkyrie", "alter role current_user superuser")


@pytest.fixture
def args(db: Args, role: Args) -> Args:
    return {**db, **role}


@pytest.mark.parametrize("statement", WRITES)
def test_a_planted_write_is_refused(statement: str, released: Args, role: Args) -> None:
    """In the database itself: a copy of one does not have all of its rights (load.py)."""
    with psycopg.connect(**{**released, **role}, autocommit=True) as c:
        assert c.execute("show default_transaction_read_only").fetchone() == ("on",)
        c.execute("set default_transaction_read_only = off")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            c.execute(statement)                                      # type: ignore[arg-type]


def test_its_limits(args: Args) -> None:
    with psycopg.connect(**args, autocommit=True) as c:
        assert {s: c.execute(f"show {s}").fetchone()                 # type: ignore[arg-type]
                for s in login.LIMITS} == {s: (v,) for s, v in login.LIMITS.items()}
    assert login.LIMITS == {"statement_timeout": "10s", "lock_timeout": "2s",
                            "idle_in_transaction_session_timeout": "5s"}


def test_it_gives_up_a_table_that_somebody_rebuilds(args: Args, db: Args) -> None:
    with psycopg.connect(**db) as builder, psycopg.connect(**args, autocommit=True) as c:
        builder.execute("lock table marts.fct_match in access exclusive mode")
        t0 = time.monotonic()
        with pytest.raises(psycopg.errors.LockNotAvailable):
            c.execute("select count(*) from marts.fct_match")
        assert 1.5 < time.monotonic() - t0 < 10


def test_a_forgotten_transaction_is_ended(args: Args) -> None:
    """So even an open one cannot hold up a build for its 15 s."""
    with psycopg.connect(**args) as c:
        c.execute("select count(*) from marts.fct_match")
        time.sleep(6.5)
        with pytest.raises(psycopg.errors.IdleInTransactionSessionTimeout):
            c.execute("select 1")


def test_no_more_than_three_connections(args: Args) -> None:
    with (psycopg.connect(**args), psycopg.connect(**args), psycopg.connect(**args),
          pytest.raises(psycopg.OperationalError, match="too many connections")):
        psycopg.connect(**args)


def test_the_password_file_is_the_owners_alone(role: Args) -> None:
    from monitoring import service
    file = service.state() / "secrets" / login.SECRET_FILE
    assert file.stat().st_mode & 0o777 == 0o600 and file.read_text() == role["password"]
    assert service.password() != role["password"]                    # the exporter's is another one


def test_without_postgres_or_a_warehouse_it_says_so(
        role: Args, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("WAREHOUSE_PORT", "1")
    assert login.main() == 1
    said = capsys.readouterr()
    assert "make warehouse-up" in said.err and role["password"] not in said.err + said.out

    class NoReader:
        def execute(self, question: str, args: object = None) -> NoReader:
            return self

        def fetchone(self) -> None:
            return None
    with pytest.raises(login.service.Refused, match="make warehouse"):
        login.prepare(NoReader(), "x", "y")                            # type: ignore[arg-type]
