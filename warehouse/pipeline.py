"""The warehouse's steps: load, build, compare, release (Phase 6, D6.4).

    make warehouse                       all four, for gold's newest cut
    make warehouse-load                  one step; its LOAD line names the load id
    make warehouse-build   LOAD_ID=7     the next ones need that id
    make warehouse-compare LOAD_ID=7
    make warehouse-release LOAD_ID=7
    make warehouse-rebuild CONFIRM=1     everything again from the lake, then the same steps

Every step can be run again, and asks no question. It prints one line `STEP {json}`.
Exit codes: 0 done, 1 failed or busy (trying again can help), 2 refused (trying again cannot).
"busy": another run, another load or a killed run's last session is at work. Nothing was done.

`make warehouse` always builds and compares, also if there is nothing new to load: a build that
was killed, or a changed seed, then heals. Whether the marts can be trusted stands in ops.status:
a build notes itself there before it touches a table, and only an equal comparison releases it.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import Any

import psycopg

from warehouse.compare import compare
from warehouse.config import ConfigError, WarehouseConfig
from warehouse.dbt_run import LOCK_TIMEOUT_S, PROJECT, lock_option, run_dbt
from warehouse.loader.errors import Busy, LoadFailed, Refused
from warehouse.loader.load import CUT_COLUMNS, load, prepare_database, replace_warehouse

EXIT_OK, EXIT_FAILED, EXIT_REFUSED = 0, 1, 2
PIPELINE_LOCK = 6002             # one step or one whole run at a time; held by the session
# Sessions that change tables. A killed run's dbt can live a moment longer than the run.
WORKERS = ("dbt", "warehouse-loader")
STEPS = ("load", "build", "compare", "release")
# Reported after each build, never a reason to stop (section 4 of the plan).
REPORTED = {
    "picks_without_known_champion":
        "select count(*) from marts.fct_player_match where champion_key = 'unknown'",
    "matches_without_known_patch":
        "select count(*) from marts.fct_match where patch_key = 'unknown'",
    "matches_outside_their_patchs_dates":
        "select count(*) from marts.fct_match as m join marts.dim_patch as p "
        "on m.patch_key = p.patch_version "
        "where m.start_time < p.released_at or m.start_time >= p.replaced_at",
    "picks_without_known_player":
        "select count(*) from marts.fct_player_match where not player_known",
    "kills_without_player":
        "select coalesce(sum(kills_without_player), 0)::bigint from marts.fct_match",
    "purchases_without_player":
        "select coalesce(sum(purchases_without_player), 0)::bigint from marts.fct_match",
    "players_flagged": "select count(*) from marts.player_flags where flagged",
    "matches_not_scored":                                 # incomplete, or not ten known players
        "select count(*) from marts.fct_match as m where not exists "
        "(select from staging.scored_picks as s where s.match_id = m.match_id)"}
# In the release's own transaction: what this release changes for the players' flags (D6b.3).
# A second release of the same build finds nothing that differs, so it adds nothing.
FLAG_CHANGES = """
insert into ops.flag_changes (build_id, load_id, player_id, flagged, score_before, score_after,
    matches_before, matches_after, rule_version)
select %s, %s, coalesce(n.player_id, o.player_id), coalesce(n.flagged, false),
    o.score, n.score, o.n_matches, n.n_matches, coalesce(n.rule_version, o.rule_version)
from marts.player_flags as n
full outer join ops.released_flags as o on n.player_id = o.player_id
where coalesce(n.flagged, false) <> coalesce(o.flagged, false)
order by 3
"""
RELEASED_FLAGS = ("delete from ops.released_flags",
                  "insert into ops.released_flags (player_id, n_matches, score, flagged, "
                  "rule_version) select player_id, n_matches, score, flagged, rule_version "
                  "from marts.player_flags")


class StepFailed(Exception):
    """A step went wrong (exit 1)."""

    def __init__(self, why: str, **more: Any) -> None:
        super().__init__(why)
        self.more = more


@dataclass
class Run:
    """One run of the pipeline: its connection holds the lock from the first step to the last."""

    conn: psycopg.Connection[Any]
    connect_args: dict[str, Any]
    lake: Path
    project: Path = PROJECT                               # tests: a copy with other seeds
    output: Path | None = None
    wait_s: float = 15                                    # for a killed run's last session
    lock_timeout_s: float = LOCK_TIMEOUT_S                # for a table that somebody reads
    after_step: Callable[[str], None] = field(default=lambda _name: None)     # only tests

    # --- before every step ----------------------------------------------------------------
    def take_lock(self) -> None:
        row = self.conn.execute("select pg_try_advisory_lock(%s)", (PIPELINE_LOCK,)).fetchone()
        if row != (True,):
            raise Busy("another warehouse run is working")
        until = time.monotonic() + self.wait_s
        while left := self.conn.execute(
                "select pid, application_name from pg_stat_activity "
                "where datname = current_database() and application_name = any(%s)",
                (list(WORKERS),)).fetchall():
            if time.monotonic() > until:
                raise Busy(f"a killed run still has sessions in Postgres: {left}")
            time.sleep(0.3)

    def blocked(self, **more: Any) -> StepFailed:
        """A reader who leaves a transaction open keeps his tables. What to do about it, and who
        has one open here. Not their statements: those can hold anything. And not Postgres' own
        processes, such as autovacuum: nobody can close their window."""
        cur = self.conn.execute(
            "select pid, usename, application_name, state, xact_start from pg_stat_activity "
            "where datname = current_database() and pid <> pg_backend_pid() "
            "and backend_type = 'client backend' and xact_start is not null order by xact_start")
        names = [c.name for c in cur.description or ()]
        return StepFailed(
            f"a table was in use for more than {self.lock_timeout_s:g} s: another session has a "
            "transaction open on it. End that one (commit, rollback, or close its window), then "
            "run the same command again", open_transactions=[
                dict(zip(names, r, strict=True)) for r in cur.fetchall()], **more)

    def one(self, sql: str, *args: Any) -> dict[str, Any] | None:
        cur = self.conn.execute(sql, args or None)                 # type: ignore[arg-type]
        row = cur.fetchone()
        return dict(zip([c.name for c in cur.description or ()], row, strict=True)) if row \
            else None

    def loaded(self, load_id: int) -> dict[str, Any]:
        row = self.one("select * from raw.loads where load_id = %s", load_id)
        if row is None:
            raise Refused(f"there is no load {load_id}")
        return row

    def newest_build(self, load_id: int) -> dict[str, Any]:
        """The marts hold what the newest build wrote, so only that one can go on."""
        row = self.one("select * from ops.builds order by build_id desc limit 1")
        if row is None or row["load_id"] != load_id:
            raise Refused(f"the newest build is not of load {load_id}, but of "
                          f"{row and row['load_id']}: the marts hold another state")
        if row["built_at"] is None:
            raise Refused(f"the newest build of load {load_id} did not end well: build it again")
        return row

    # --- the steps ------------------------------------------------------------------------
    def load(self) -> dict[str, Any]:
        return load(self.conn, self.lake)

    def build(self, load_id: int) -> dict[str, Any]:
        self.loaded(load_id)
        newest = self.one("select max(load_id) as load_id from ops.builds")
        if newest and newest["load_id"] and newest["load_id"] > load_id:
            raise Refused(f"the marts were built for load {newest['load_id']} already, load "
                          f"{load_id} is older")
        row = self.one("insert into ops.builds (load_id) values (%s) returning build_id", load_id)
        assert row
        r = run_dbt(["build"], self.connect_args, load_id=load_id, project=self.project,
                    output=self.output, lock_timeout_s=self.lock_timeout_s)
        if r.returncode != 0:
            text = r.stdout + r.stderr
            if "REFUSED: " in text:                       # warehouse/dbt/macros/load_id.sql
                raise Refused(text.split("REFUSED: ", 1)[1].splitlines()[0].strip())
            if "due to lock timeout" in text:
                raise self.blocked(failed=self.failed_nodes())
            raise StepFailed(f"dbt ended with {r.returncode}", failed=self.failed_nodes(),
                             dbt=text.strip()[-600:])
        self.conn.execute("update ops.builds set built_at = clock_timestamp() "
                          "where build_id = %s", (row["build_id"],))
        reported = {}
        for name, sql in REPORTED.items():
            found = self.conn.execute(sql).fetchone()              # type: ignore[arg-type]
            reported[name] = found[0] if found else None
        return {"status": "built", "load_id": load_id, **row, "reported": reported}

    def failed_nodes(self) -> list[str]:
        """The models and tests that failed, from dbt's own result file."""
        path = (self.output or self.project) / "target" / "run_results.json"
        try:
            results = json.loads(path.read_text(encoding="utf-8"))["results"]
        except (OSError, ValueError, KeyError):
            return []
        return [f"{x['unique_id'].split('.')[2]}: {x['status']}" for x in results
                if x["status"] in ("error", "fail")]

    def compare(self, load_id: int) -> dict[str, Any]:
        build = self.newest_build(load_id)
        found = compare(self.conn, self.lake, self.loaded(load_id))
        equal = found["differences"] == 0
        self.conn.execute("update ops.builds set compared_at = clock_timestamp(), equal = %s "
                          "where build_id = %s", (equal, build["build_id"]))
        if not equal:
            raise StepFailed(f"the marts differ from gold at load {load_id}'s cut", **found)
        return {"status": "equal", "load_id": load_id, "build_id": build["build_id"], **found}

    def release(self, load_id: int) -> dict[str, Any]:
        build, row = self.newest_build(load_id), self.loaded(load_id)
        if not build["equal"]:
            raise Refused(f"build {build['build_id']} of load {load_id} was not found equal to "
                          "gold: compare it first")
        with self.conn.transaction():
            self.conn.execute(
                "insert into ops.releases (build_id, load_id, gold_run_id, silver_version, "
                "late_version, dlq_version, resolutions_version, matches, champion_rows) "
                "values (%s, %s, %s, %s, %s, %s, %s, (select count(*) from marts.fct_match), "
                "(select count(*) from marts.champion_patch_stats)) on conflict do nothing",
                (build["build_id"], load_id, row["gold_run_id"], *(row[c] for c in CUT_COLUMNS)))
            changes = self.conn.execute(FLAG_CHANGES, (build["build_id"], load_id)).rowcount
            self.after_step("flags_noted")
            for statement in RELEASED_FLAGS:
                self.conn.execute(statement)
        return {"status": "released", "load_id": load_id, "build_id": build["build_id"],
                "gold_run_id": row["gold_run_id"], "flag_changes": changes}

    def rebuild(self) -> dict[str, Any]:
        return replace_warehouse(self.conn, self.lake)


def step(name: str, run: Callable[[], dict[str, Any]], say: Callable[[str], None]
         ) -> tuple[int, dict[str, Any]]:
    """Runs one step and says how it went, in one line."""
    t0 = time.monotonic()
    try:
        out, code = run(), EXIT_OK
    except Refused as exc:
        out, code = {"status": "refused", "why": str(exc)}, EXIT_REFUSED
    except Busy as exc:
        out, code = {"status": "busy", "why": str(exc)}, EXIT_FAILED
    except StepFailed as exc:
        out, code = {"status": "failed", "why": str(exc), **exc.more}, EXIT_FAILED
    except subprocess.TimeoutExpired as exc:
        out, code = {"status": "failed", "why": f"dbt did not end within {exc.timeout:.0f} s and "
                     "was stopped"}, EXIT_FAILED
    except (LoadFailed, psycopg.Error, OSError, ValueError) as exc:
        out, code = {"status": "failed", "error": type(exc).__name__,
                     "why": str(exc).strip()[:500]}, EXIT_FAILED
    out = {**out, "seconds": round(time.monotonic() - t0, 2)}
    say(f"{name.upper()} {json.dumps(out, default=str, ensure_ascii=False)}")
    return code, out


def run_steps(connect_args: dict[str, Any], lake: Path, names: tuple[str, ...],
              load_id: int | None = None, say: Callable[[str], None] = print,
              **options: Any) -> int:
    """Runs the steps in order and ends at the first one that is not done."""
    conn: psycopg.Connection[Any] | None = None
    run: Run | None = None
    code = EXIT_OK

    def do(name: str) -> dict[str, Any]:
        nonlocal conn, run
        first = run is None
        if run is None:
            limit = lock_option(options.get("lock_timeout_s", LOCK_TIMEOUT_S))
            conn = psycopg.connect(**connect_args, application_name="warehouse", autocommit=True,
                                   options=f"-c timezone=UTC {limit}")
            run = Run(conn, connect_args, lake, **options)
        try:
            if first:
                run.take_lock()
                prepare_database(run.conn)
            if name in ("load", "rebuild"):
                return dict(getattr(run, name)())
            assert load_id is not None
            return dict(getattr(run, name)(load_id))
        except psycopg.errors.LockNotAvailable as exc:
            raise run.blocked() from exc

    try:
        for name in names:
            code, out = step(name, partial(do, name), say)
            if code != EXIT_OK:
                break
            load_id = out["load_id"]
            if run is not None:
                run.after_step(name)
    finally:
        if conn is not None:
            conn.close()                      # the lock goes with it
    return code


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Load, build, compare and release the warehouse")
    p.add_argument("step", choices=("all", *STEPS, "rebuild"))
    p.add_argument("--load-id", type=int, help="the load of build, compare and release")
    p.add_argument("--lake", type=Path, default=Path("data/lake"))
    p.add_argument("--confirm", default="", help="1: rebuild drops raw, staging and marts")
    a = p.parse_args(argv)
    names = {"all": STEPS, "rebuild": ("rebuild", *STEPS[1:])}.get(a.step, (a.step,))

    def refuse(why: str) -> int:
        print(f"{names[0].upper()} " + json.dumps({"status": "refused", "why": why}))
        return EXIT_REFUSED
    if a.step in STEPS[1:] and a.load_id is None:
        return refuse(f"{a.step} needs the load id: make warehouse-{a.step} LOAD_ID=...")
    if a.step == "rebuild" and a.confirm != "1":
        return refuse("a rebuild drops the schemas raw, staging and marts and loads everything "
                      "again from the lake: make warehouse-rebuild CONFIRM=1")
    try:
        args = WarehouseConfig.load().connect_args()
    except ConfigError as exc:
        return refuse(str(exc))
    return run_steps(args, a.lake, names, a.load_id)


if __name__ == "__main__":
    sys.exit(main())
