"""ops.flag_changes: a flag that comes, goes and comes back, with a SIGKILL in between (D6b.3).

The matches are those of test_player_flags.py, written straight into raw: no lake. So the compare
step, which needs gold's files, is replaced by the note that it leaves behind. Build and release are
the pipeline's own steps. The kill hits a real process, inside the release's transaction."""

from __future__ import annotations

import signal
import subprocess
import sys
from pathlib import Path
from typing import Any

import psycopg

from tests.warehouse.lakes import lake_at
from tests.warehouse.pipelines import Result, execute, pipeline, query, status
from tests.warehouse.random_matches import START, event, load_rows
from tests.warehouse.test_player_flags import A, B, match, three_loads
from warehouse.config import WarehouseConfig
from warehouse.dbt_run import ROOT
from warehouse.loader.load import prepare_database
from warehouse.pipeline import run_steps

HISTORY = "select load_id, player_id, flagged, round(score_before::numeric, 4)::float as before, " \
          "round(score_after::numeric, 4)::float as after, matches_before, matches_after, " \
          "rule_version from ops.flag_changes order by change_id"
Line = tuple[Any, ...]


def history(db: dict[str, Any]) -> list[Line]:
    return [tuple(r.values()) for r in query(db, HISTORY)]


def released_scores(db: dict[str, Any]) -> list[dict[str, Any]]:
    return query(db, "select * from ops.released_flags order by player_id")


def built_and_compared(db: dict[str, Any], tmp: Path, load: int) -> None:
    r = pipeline(db, tmp, tmp, "build", load_id=load)
    assert r.code == 0, r
    execute(db, "update ops.builds set compared_at = now(), equal = true "
                f"where load_id = {load} and built_at is not null")


def release(db: dict[str, Any], tmp: Path, load: int) -> Result:
    r = pipeline(db, tmp, tmp, "release", load_id=load)
    assert r.code == 0, r
    return r


def killed_release(db: dict[str, Any], load: int) -> None:
    """A real release step, killed after it wrote the history and before its commit."""
    p = subprocess.Popen([sys.executable, "-m", "tests.warehouse.test_flag_history", db["dbname"],
                          str(load)], cwd=ROOT, text=True, stdin=subprocess.PIPE,
                         stdout=subprocess.PIPE)
    assert p.stdout and p.stdout.readline().strip() == "AT flags_noted"
    [seen] = query(db, "select state, query from pg_stat_activity where application_name = "
                       "'warehouse' and datname = current_database()")
    assert seen["state"] == "idle in transaction" and "ops.flag_changes" in seen["query"]
    p.kill()
    assert p.wait(10) == -signal.SIGKILL


def child(dbname: str, load: int) -> int:
    def stop(name: str) -> None:
        if name == "flags_noted":
            print(f"AT {name}", flush=True)
            sys.stdin.readline()

    return run_steps(WarehouseConfig.load().connect_args(dbname), Path("."), ("release",), load,
                     after_step=stop)


ON = (1, "a1", True, None, 4.5185, None, 3, 1)
OFF = (2, "a1", False, 4.5185, 3.3541, 3, 3, 1)
ON_AGAIN = (3, "a1", True, 3.3541, 5.0, 3, 4, 1)


def test_a_flag_comes_goes_and_comes_back_with_a_kill_in_between(db: dict[str, Any],
                                                                 tmp_path: Path) -> None:
    with psycopg.connect(**db, autocommit=True) as conn:
        prepare_database(conn)
        loads = three_loads()
        load_rows(conn, 1, loads[1])
        built_and_compared(db, tmp_path, 1)
        assert history(db) == []                                # built, but nobody was told
        assert release(db, tmp_path, 1).last["flag_changes"] == 1
        assert release(db, tmp_path, 1).last["flag_changes"] == 0            # the same step again
        assert history(db) == [ON] and len(released_scores(db)) == 10

        load_rows(conn, 2, loads[2])
        built_and_compared(db, tmp_path, 2)
        before = released_scores(db)
        killed_release(db, 2)
        assert history(db) == [ON] and released_scores(db) == before
        assert status(db) == (2, False, 2)                      # nothing of the release is there
        release(db, tmp_path, 2)
        assert history(db) == [ON, OFF] and status(db) == (2, True, 2)

        load_rows(conn, 3, loads[3])
        built_and_compared(db, tmp_path, 3)
        release(db, tmp_path, 3)
    assert history(db) == [ON, OFF, ON_AGAIN]


def test_a_flag_that_was_never_released_leaves_no_trace(db: dict[str, Any], tmp_path: Path) -> None:
    """Load 1 would flag a1, load 2 takes it away again; only load 2 is released."""
    with psycopg.connect(**db, autocommit=True) as conn:
        prepare_database(conn)
        for load, rows in list(three_loads().items())[:2]:
            load_rows(conn, load, rows)
            built_and_compared(db, tmp_path, load)
    assert release(db, tmp_path, 2).last["flag_changes"] == 0
    assert history(db) == [] and len(released_scores(db)) == 10


def test_a_player_whose_matches_no_longer_count_loses_the_flag(db: dict[str, Any], tmp_path: Path
                                                               ) -> None:
    """A late second end makes m2 incomplete. Two matches are left, so no player has a row."""
    second_end = event("match_end", "m2", START, "14.3", "EUW", event_id="m2-again", match_seq=30,
                       winning_team="red", duration_s=900, source="late")
    with psycopg.connect(**db, autocommit=True) as conn:
        prepare_database(conn)
        rows = [r for i in (1, 2, 3) for r in match(f"m{i}", A, B, {"a1": 4, "a2": 1})]
        for load, new in ((1, rows), (2, [second_end])):
            load_rows(conn, load, new)
            built_and_compared(db, tmp_path, load)
            release(db, tmp_path, load)
    assert history(db) == [(1, "a1", True, None, 5.8095, None, 3, 1),    # (12 - 3) / sqrt(2.4)
                           (2, "a1", False, 5.8095, None, 3, None, 1)]
    assert released_scores(db) == []


def test_a_rebuild_keeps_the_history(db: dict[str, Any], tmp_path: Path) -> None:
    """The real rebuild step, which drops raw, staging and marts. What it loads instead (the
    fixture lake) does not matter here."""
    with psycopg.connect(**db, autocommit=True) as conn:
        prepare_database(conn)
        load_rows(conn, 1, three_loads()[1])
    built_and_compared(db, tmp_path, 1)
    release(db, tmp_path, 1)
    before = released_scores(db)
    assert history(db) == [ON] and len(before) == 10
    r = pipeline(db, lake_at(3, tmp_path), tmp_path, "rebuild")
    assert (r.code, r.last["status"], r.last["load_id"]) == (0, "reloaded", 2), r
    assert query(db, "select distinct load_id from raw.events") == [{"load_id": 2}]
    assert history(db) == [ON] and released_scores(db) == before


if __name__ == "__main__":
    sys.exit(child(sys.argv[1], int(sys.argv[2])))
