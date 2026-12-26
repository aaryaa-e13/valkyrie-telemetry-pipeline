"""The dashboard and a build at the same time (Phase 9): neither may harm the other.

Two ways of reading look right. The first test of each pair shows our way, the second that the
other way is really wrong here, so that the first can go red."""

from __future__ import annotations

import contextlib
import threading
import time
from collections import defaultdict
from pathlib import Path

import psycopg

from dashboard.postgres import PostgresSource
from dashboard.source import NotReleased
from dashboard.tables import TABLES
from tests.dashboard.conftest import Args, Open
from tests.warehouse.lakes import lake_at
from tests.warehouse.pipelines import pipeline, query

STEPS = ("build", "compare", "release")


def test_an_open_page_does_not_hold_up_the_pipeline(db: Args, role: Args, show: Open,
                                                    tmp_path: Path) -> None:
    pages = [show(p, db) for p in ("champions", "matches", "players")]
    assert query(db, "select * from pg_stat_activity where datname = current_database() "
                     f"and usename = '{role['user']}'") == []
    r = pipeline(db, lake_at(3, tmp_path), tmp_path)
    assert r.code == 0 and r.last["status"] == "released", r
    for at in pages:
        at.run()
        assert not at.warning or "A new build" not in at.warning[0].value
        assert {m.label: m.value for m in at.metric}["Build"] == "2"


def test_a_page_with_an_open_transaction_would(db: Args, role: Args, tmp_path: Path) -> None:
    """psycopg without autocommit: the first SELECT opens a transaction. The login's own limit of
    5 s would end it, so it is taken off here, and the pipeline's 15 s are made 2."""
    with psycopg.connect(**{**db, **role}) as page:
        page.execute("set idle_in_transaction_session_timeout = 0")
        page.execute("select count(*) from marts.champion_patch_stats")
        r = pipeline(db, lake_at(3, tmp_path), tmp_path, lock_timeout_s=2)
        assert r.code == 1 and "another session has a transaction open" in r.last["why"], r
        assert r.last["open_transactions"][0]["usename"] == role["user"]


def test_one_snapshot_transaction_per_page_would_show_empty_tables(db: Args, role: Args,
                                                                   tmp_path: Path) -> None:
    """REPEATABLE READ, begun before a build: afterwards dbt's new tables have no rows in it, no
    error comes, and ops.status in it still says that build 1 is released."""
    with psycopg.connect(**{**db, **role}) as page:
        page.execute("set idle_in_transaction_session_timeout = 0")
        page.commit()
        page.execute("set transaction isolation level repeatable read")
        page.execute("select * from ops.releases")
        assert pipeline(db, lake_at(3, tmp_path), tmp_path).code == 0
        assert page.execute("select build_id, released from ops.status").fetchone() == (1, True)
        assert page.execute("select count(*) from marts.champion_patch_stats").fetchone() == (0,)
    assert query(db, "select count(*) as n from marts.champion_patch_stats")[0]["n"] > 0


def test_as_fast_as_possible_while_two_builds_run(db: Args, role: Args, tmp_path: Path) -> None:
    """Every answer is one of the released states, whole. Beside it a reader without the rule
    collects what the rule protects from."""
    answers: dict[int, set[str]] = defaultdict(set)
    counts, unruled = [0, 0], set()
    stop, broken = threading.Event(), []

    def by_the_rule() -> None:
        while not stop.is_set():
            s = PostgresSource({**db, **role}, retry_s=0)         # a new one: it remembers nothing
            try:
                a = s.once()
            except NotReleased:
                counts[1] += 1
                continue
            except Exception as exc:                              # noqa: BLE001
                broken.append(repr(exc))
                return
            counts[0] += 1
            answers[a.release.build_id].add(repr({n: sorted(map(repr, a.rows(n)))
                                                  for n in TABLES}))

    def without_it() -> None:
        while not stop.is_set():
            with (psycopg.connect(**{**db, **role}, autocommit=True) as conn,
                  contextlib.suppress(psycopg.Error)):
                unruled.add(tuple(conn.execute(
                    f"select md5(coalesce(string_agg(t::text, '' order by t::text), '')) "
                    f"from {n} as t").fetchone()[0]                   # type: ignore
                    for n in TABLES))

    readers = [threading.Thread(target=f) for f in (by_the_rule, without_it)]
    for t in readers:
        t.start()
    try:
        time.sleep(1)
        assert pipeline(db, lake_at(3, tmp_path), tmp_path).code == 0
        assert pipeline(db, tmp_path / "lake3", tmp_path, *STEPS, load_id=2).code == 0
        time.sleep(1)
    finally:
        stop.set()
        for t in readers:
            t.join(30)
    assert not broken, broken
    print(f"shown {counts[0]} answers, {counts[1]} times not; states without the rule: "
          f"{len(unruled)}")
    assert counts[0] >= 10 and counts[1] >= 10
    assert {1, 3} <= answers.keys() <= {1, 2, 3}
    assert all(len(states) == 1 for states in answers.values())
    true_states = {s for states in answers.values() for s in states}
    assert len(unruled) > len(true_states)                        # mixed ones really happen
