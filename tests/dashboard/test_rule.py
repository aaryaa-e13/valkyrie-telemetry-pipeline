"""The rule for reading (Phase 9): the numbers of one released build, or the last good ones with the
reason. Every fault here is planted at a fixed step of a read."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import psycopg
import pytest

from dashboard.postgres import PostgresSource
from dashboard.source import Away, NotReleased, SourceError, open_source
from dashboard.tables import TABLES, Answer, as_table
from tests.dashboard.conftest import Args, Open, texts
from tests.warehouse.conftest import scratch_database
from tests.warehouse.lakes import lake_at
from tests.warehouse.pipelines import execute, pipeline, query
from warehouse.loader.load import prepare_database


def at_step(step: str, act: Callable[[], object], times: int = 1) -> Callable[[str], None]:
    """Does something in the middle of a read, the first `times` times that it gets there."""
    left = [times]

    def hook(name: str) -> None:
        if name == step and left[0]:
            left[0] -= 1
            act()
    return hook


def source(db: Args, role: Args, hook: Callable[[str], None] = lambda _: None) -> PostgresSource:
    return PostgresSource({**db, **role}, retry_s=0.1, after_step=hook)


def is_the_warehouse_now(answer: Answer, db: Args) -> bool:
    """Every table and column, read by the owner in one go."""
    with psycopg.connect(**db, options="-c timezone=UTC") as conn:
        for name, columns in TABLES.items():
            rows = conn.execute(f"select {', '.join(columns)} from {name}").fetchall()  # type: ignore
            if sorted(map(repr, as_table(name, rows).to_pylist())) != sorted(
                    map(repr, answer.rows(name))):
                return False
    return True


def test_a_quiet_warehouse(db: Args, role: Args) -> None:
    s = source(db, role)
    answer = s.read()
    assert (answer.release.build_id, answer.release.equal, answer.note) == (1, True, "")
    assert is_the_warehouse_now(answer, db)
    assert s.read() is answer                                 # same release: nothing is read again


def test_a_whole_pipeline_between_two_reads(db: Args, role: Args, tmp_path: Path) -> None:
    """Status, then a new release, then the tables: the first try is thrown away."""
    codes = []
    s = source(db, role, at_step("status", lambda: codes.append(
        pipeline(db, lake_at(3, tmp_path), tmp_path).code)))
    answer = s.read()
    assert codes == [0]
    assert (answer.release.build_id, answer.note) == (2, "") and is_the_warehouse_now(answer, db)


def new_build(db: Args) -> Callable[[], object]:
    return lambda: execute(db, "insert into ops.builds (load_id) values (1)")


@pytest.mark.parametrize("step", ["status", "marts.fct_match", "ops.flag_changes"])
def test_a_build_that_starts_between(db: Args, role: Args, step: str) -> None:
    with pytest.raises(NotReleased, match="^A new build is running.$"):
        source(db, role, at_step(step, new_build(db))).read()


def test_then_the_last_good_numbers_stay(db: Args, role: Args, show: Open) -> None:
    s = source(db, role)
    good = s.read()
    at = show("champions", db)                                # the page's own source reads build 1
    before = at.dataframe[0].value
    new_build(db)()
    kept = s.read()
    assert (kept.release, kept.tables) == (good.release, good.tables)
    assert kept.note == "A new build is running."
    at.run()
    [warning] = at.warning
    assert warning.value == ("A new build is running. Below are the last good numbers, released "
                             f"{good.release.released_at:%Y-%m-%d %H:%M} UTC.")
    assert at.dataframe[0].value.equals(before)


def test_a_release_while_we_read_is_read_next(db: Args, role: Args) -> None:
    """The old and the new build are both released, and still the numbers do not count."""
    def release() -> None:
        execute(db, "insert into ops.builds (load_id, built_at, compared_at, equal) "
                    "values (1, now(), now(), true)")
        execute(db, "insert into ops.releases select b.build_id, r.load_id, r.gold_run_id, "
                    "r.silver_version, r.late_version, r.dlq_version, r.resolutions_version, "
                    "r.matches, r.champion_rows from ops.releases as r, "
                    "(select max(build_id) as build_id from ops.builds) as b")
    answer = source(db, role, at_step("marts.fct_match", release)).read()
    assert (answer.release.build_id, answer.note) == (2, "")


@pytest.mark.parametrize("change, says", [
    ("", "A new build is running."),
    ("started_at = now() - interval '20 minutes'", "started 20 minutes ago and was never released"),
    ("compared_at = now(), equal = false", "differs from Spark's gold, so it was not released")])
def test_why_the_newest_build_does_not_count(db: Args, role: Args, change: str, says: str) -> None:
    new_build(db)()
    if change:
        execute(db, f"update ops.builds set {change} where build_id = 2")
    with pytest.raises(NotReleased, match=says):
        source(db, role).read()


def test_no_release_at_all(role: Args, show: Open) -> None:
    with scratch_database() as empty:
        with pytest.raises(SourceError, match="never loaded: run make warehouse"):
            source(empty, role).read()
        with psycopg.connect(**empty, autocommit=True) as owner:
            prepare_database(owner)
        with pytest.raises(SourceError, match="Nothing was ever released"):
            source(empty, role).read()
        for page in ("champions", "matches", "players"):
            at = show(page, empty)
            assert [e.value for e in at.error] == [
                "Nothing was ever released in this warehouse: run make warehouse."]
            assert not at.metric and not at.dataframe


@pytest.mark.parametrize("table", ["marts.fct_match", "marts.player_flags", "ops.flag_changes"])
def test_a_missing_table(db: Args, role: Args, table: str) -> None:
    s = source(db, role)
    s.read()
    execute(db, f"alter table {table} rename to gone")
    with pytest.raises(NotReleased, match=r"cannot be read \(UndefinedTable\). Run make warehouse"):
        source(db, role).read()
    assert s.read().note == ""                                # nothing new: the good ones, unread


def test_a_rebuild_drops_all_tables(db: Args, role: Args, tmp_path: Path) -> None:
    """make warehouse-rebuild: between its first step and its last, the marts are not there."""
    lake = lake_at(2, tmp_path)
    s = source(db, role, at_step("status", lambda: pipeline(db, lake, tmp_path, "rebuild")))
    with pytest.raises(NotReleased, match="A new build is running."):
        s.read()
    load = query(db, "select max(load_id) as id from raw.loads")[0]["id"]
    assert pipeline(db, lake, tmp_path, "build", "compare", "release", load_id=load).code == 0
    answer = s.read()                                         # the rebuild itself was build 2
    assert (answer.release.build_id, answer.note) == (3, "") and is_the_warehouse_now(answer, db)


def test_a_login_without_the_right_to_read(db: Args, role: Args) -> None:
    execute(db, "revoke usage on schema marts, ops from reader")
    with pytest.raises(Away, match=r"cannot be read \(InsufficientPrivilege\). Start the dash"):
        source(db, role).read()


def test_a_table_that_is_locked(db: Args, role: Args) -> None:
    with psycopg.connect(**db) as builder:
        builder.execute("lock table marts.fct_match in access exclusive mode")
        with pytest.raises(NotReleased, match="A new build is running."):
            source(db, role).once()


def test_postgres_is_off(db: Args, role: Args, show: Open, monkeypatch: pytest.MonkeyPatch) -> None:
    s = source(db, role)
    good = s.read()
    s.connect_args["port"] = 1
    assert (s.read().tables, s.read().note) == (
        good.tables, "Postgres does not answer: run make warehouse-up.")
    monkeypatch.setenv("WAREHOUSE_PORT", "1")
    at = show("matches", db)
    assert [e.value for e in at.error] == ["Postgres does not answer: run make warehouse-up."]


def test_a_wrong_password_is_never_printed(
        db: Args, role: Args, show: Open, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
        capfd: pytest.CaptureFixture[str]) -> None:
    secret = "wrong-0123456789abcdef"
    (tmp_path / "secrets").mkdir()
    (tmp_path / "secrets" / "dashboard_pg").write_text(secret)
    monkeypatch.setenv("VALKYRIE_STATE", str(tmp_path))
    at = show("players", db)
    assert "Postgres refuses the dashboard's login" in at.error[0].value
    s = open_source()
    with pytest.raises(Away) as error:
        s.read()
    said = capfd.readouterr()
    everything = "\n".join([texts(at), said.out, said.err, repr(error.value), repr(vars(s)),
                            repr(error.value.__cause__)])
    assert secret not in everything and role["password"] not in everything


def test_an_unknown_source_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(SourceError, match="can be postgres or snapshot"):
        open_source({"DASHBOARD_SOURCE": "csv"})
