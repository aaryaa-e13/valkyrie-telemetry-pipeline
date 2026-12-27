"""Slice 6a (D3.11): the independent VACUUM list, the job's refusals, and the wrapper's
order of checks (leases, preconditions, backup, checks after) on a fake lake."""

from __future__ import annotations

import json
import os
import shutil
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from common import delta_log
from e2e import faults_check as fc
from e2e import maintenance_run as mr
from e2e.replay_run import State
from streaming import lease
from streaming import log_protection as lp
from streaming import maintenance as m

DAY = 86400.0
NOW = 1_800_000_000.0
CUT = {"silver_version": 3, "late_version": 1, "dlq_version": 1, "resolutions_version": 0}
SAVED = datetime.fromtimestamp(NOW - 3600, UTC).isoformat()     # an approved list, 1 h old


# --- a fake Delta table -----------------------------------------------------------------------

def commit(t: Path, v: int, rows: list[dict[str, Any]] | None = None, *,
           op: str = "WRITE", data_change: bool = True, remove: str | None = None,
           removed_at: float = NOW, name: str | None = None) -> str | None:
    """Write commit v of table t: optionally one parquet file of `rows` and a remove."""
    (t / "_delta_log").mkdir(parents=True, exist_ok=True)
    acts: list[dict[str, Any]] = [{"commitInfo": {"operation": op}}]
    path = None
    if rows is not None:
        path = name or f"part-{v:05d}.parquet"
        pq.write_table(pa.Table.from_pylist(rows), t / path)
        acts.append({"add": {"path": path, "dataChange": data_change,
                             "stats": json.dumps({"numRecords": len(rows)})}})
    if remove:
        acts.append({"remove": {"path": remove, "dataChange": data_change,
                                "deletionTimestamp": int(removed_at * 1000)}})
    (t / "_delta_log" / f"{v:020d}.json").write_text(
        "".join(json.dumps(a) + "\n" for a in acts))
    return path


def orphan(t: Path, name: str, rows: int, age_days: float) -> None:
    pq.write_table(pa.table({"x": list(range(rows))}), t / name)
    os.utime(t / name, (NOW - age_days * DAY, NOW - age_days * DAY))


# --- the independent list ---------------------------------------------------------------------

def test_vacuum_candidates_lists_old_orphans_and_old_removes_only(tmp_path: Path) -> None:
    t = tmp_path / "t"
    commit(t, 0, [{"x": 1}], name="a.parquet")
    commit(t, 1, [{"x": 2}], name="b.parquet")
    commit(t, 2, [{"x": 1}], op="OPTIMIZE", data_change=False, name="c.parquet",
           remove="a.parquet", removed_at=NOW - 8 * DAY)
    commit(t, 3, None, remove="b.parquet", removed_at=NOW - 1 * DAY)      # too young
    orphan(t, "o-old.parquet", 0, 8)
    orphan(t, "o-new.parquet", 0, 1)
    orphan(t, "o-rows.parquet", 2, 9)
    (t / ".hidden.parquet").write_text("x")                               # hidden: never
    got = fc.vacuum_candidates(t, NOW, 168)
    by = {e["path"]: e for e in got["files"]}
    assert sorted(by) == ["a.parquet", "o-old.parquet", "o-rows.parquet"]
    assert (by["a.parquet"]["kind"], by["o-old.parquet"]["kind"]) == ("removed", "orphan")
    assert by["o-rows.parquet"]["rows"] == 2
    assert (got["young_orphans"], got["young_removed"], got["live_files"]) == (1, 1, 1)


def test_vacuum_candidates_refuses_without_commit_0(tmp_path: Path) -> None:
    t = tmp_path / "t"
    commit(t, 0, [{"x": 1}])
    commit(t, 1, [{"x": 2}])
    (t / "_delta_log" / f"{0:020d}.json").unlink()
    with pytest.raises(ValueError, match="commit 0"):
        fc.vacuum_candidates(t, NOW, 168)


def test_compare_vacuum_lists() -> None:
    ind = {"files": [{"path": "a", "kind": "orphan", "rows": 0},
                     {"path": "b", "kind": "orphan", "rows": 3}]}
    assert fc.compare_vacuum_lists(["a"], ind, ["a"]) == [
        "independent list only: b", "orphan with 3 rows: b",
        "listed file is in the newest version: a"]
    assert fc.compare_vacuum_lists(["a", "c"], {"files": ind["files"][:1]}) == [
        "dry run only: c"]
    assert fc.compare_vacuum_lists([], {"files": []}) == []


def test_log_readers(tmp_path: Path) -> None:
    t = tmp_path / "t"
    commit(t, 0, [{"x": 1}])
    commit(t, 1, [{"x": 1}], op="OPTIMIZE", data_change=False, remove="part-00000.parquet")
    commit(t, 2, [{"x": 2}])
    commit(t, 3, None, op="VACUUM START")
    assert fc.data_change_commits(t, 0) == [2]
    assert fc.operations_after(t, 1) == [(2, "WRITE"), (3, "VACUUM START")]
    assert (fc.last_operation(t, "OPTIMIZE"), fc.last_operation(t, "MERGE")) == (1, None)
    assert fc.missing_referenced(t) == []
    (t / "part-00000.parquet").unlink()            # listed by version 0: must be reported
    assert fc.missing_referenced(t) == ["part-00000.parquet"]
    counts = [sum(live.values()) for _, live in delta_log.states(delta_log.read_commits(t))]
    assert counts == [1, 1, 2, 2]


def test_incomplete_and_newest_completed_cut() -> None:
    rows = [{"run_id": 1, "phase": "started", **CUT}, {"run_id": 1, "phase": "completed", **CUT},
            {"run_id": 2, "phase": "started", **{**CUT, "silver_version": 9}}]
    assert fc.incomplete(rows, "run_id") == [2]
    assert fc.newest_completed_cut(rows, "run_id") == (1, (3, 1, 1, 0))
    assert fc.newest_completed_cut(rows[2:], "run_id") is None


# --- the job's refusals (no Spark) ------------------------------------------------------------

def test_the_job_refuses_gold_tables_short_retention_and_unknown_names() -> None:
    with pytest.raises(m.Refused, match="R13g"):
        m.parse_tables("vacuum", "control,match_results")
    with pytest.raises(m.Refused, match="needs --tables"):
        m.parse_tables("vacuum", "")
    with pytest.raises(m.Refused, match="unknown"):
        m.parse_tables("optimize", "silver,nope")
    assert m.parse_tables("optimize", None) == ["silver", "control"]
    assert m.parse_tables("vacuum-dry", "")[-1] == "champion_patch_stats"
    with pytest.raises(m.Refused, match="below 168"):
        m.check_retain(167)
    assert m.check_retain(168) == 168
    assert m.main(["--op", "vacuum", "--tables", "gold_runs", "--retain-hours", "24"]) == 2


def test_the_job_refuses_optimize_and_vacuum_on_an_unprotected_table(tmp_path: Path) -> None:
    paths = lake(tmp_path)
    protect(paths, ["control"], value="true")
    protect(paths, ["late"], value=None)
    lk = str(paths.lake)
    for op in ("optimize", "vacuum"):
        with pytest.raises(m.Refused, match=rf"maintenance {op} refuses to start.*2 table"):
            m.check_protected(op, ["silver", "control", "late"], lk)
    m.check_protected("optimize", ["silver"], lk)               # protected: goes on
    m.check_protected("optimize", ["match_results"], lk)        # no table yet: goes on
    for op in ("vacuum-dry", "check-versions", "log-protect"):  # write no commit, or fix it
        m.check_protected(op, ["control", "late"], lk)
    # main refuses before Spark starts (pyspark is not even imported on the laptop)
    assert m.main(["--op", "optimize", "--tables", "control", "--lake", lk]) == 2
    assert m.main(["--op", "vacuum", "--tables", "late", "--lake", lk]) == 2


def test_the_job_needs_both_leases_on_the_live_lake_only(tmp_path: Path) -> None:
    m.check_leases(str(tmp_path), "")                  # a copy: no lease needed
    with pytest.raises(m.Refused, match="not held"):
        m.check_leases(m.LIVE_LAKE, "mt-x")


def test_relative_to_table(tmp_path: Path) -> None:
    t = tmp_path / "tab"
    t.mkdir()
    assert m.relative_to_table(str(t), f"file:{t}/a%20b.parquet") == "a b.parquet"
    assert m.relative_to_table(str(t), f"{t}/p=1/c.parquet") == "p=1/c.parquet"
    with pytest.raises(ValueError, match="outside"):
        m.relative_to_table(str(t), f"{tmp_path}/other/c.parquet")


# --- the wrapper on a fake lake ---------------------------------------------------------------

Q = State("q-1", 5, 5, 5)


def protect(paths: mr.Paths, names: Sequence[str] = tuple(mr.TABLES),
            value: str | None = lp.PROTECTED) -> None:
    """Version 0 of each existing named table gets the metaData action a table of our
    sessions has, with Delta's log cleanup set to `value` (None: not set; D4.1)."""
    for name in names:
        f = paths.table(name) / "_delta_log" / f"{0:020d}.json"
        if not f.exists():
            continue
        acts = [json.loads(x) for x in f.read_text().splitlines() if x.strip()]
        acts = [a for a in acts if "metaData" not in a]
        conf = {} if value is None else {lp.PROPERTY: value}
        acts.insert(1, {"metaData": {"id": f"id-{name}", "configuration": conf}})
        f.write_text("".join(json.dumps(a) + "\n" for a in acts))


def lake(tmp_path: Path, *, bronze_newest: int = 4, extra_silver: bool = False,
         gold_cut: dict[str, int] | None = None, gold_started_only: bool = False,
         optimize_silver_at: int | None = None, protected: bool = True) -> mr.Paths:
    """Bronze v0..bronze_newest, silver consumed through v4; one control row and one
    completed gold run at CUT. `protected`: every table's version 0 says Delta's log
    cleanup is off, as tables made by our sessions do (D4.1)."""
    paths = mr.Paths(tmp_path / "data")
    for v in range(bronze_newest + 1):
        commit(paths.table("bronze"), v, [{"event_id": f"e{v}"}])
    for name, newest in zip(mr.CUT_TABLES, CUT.values(), strict=True):
        for v in range(newest + 1):
            commit(paths.table(name), v, [{"event_id": f"{name}{v}"}])
    if optimize_silver_at is not None:
        commit(paths.table("silver"), optimize_silver_at, [{"event_id": "o"}], op="OPTIMIZE",
               data_change=False)
    if extra_silver:
        commit(paths.table("silver"), 4, [{"event_id": "late"}])
    commit(paths.table("control"), 0, [{"silver_query_id": "q-1", "batch_id": 5, **CUT}])
    commit(paths.table("replays"), 0, [{"replay_id": "rp-0", "phase": "completed",
                                        **{k: 0 for k in CUT}}])
    runs = [{"run_id": 1, "phase": "started", **(gold_cut or CUT)}]
    if not gold_started_only:
        runs.append({"run_id": 1, "phase": "completed", **(gold_cut or CUT)})
    commit(paths.table("gold_runs"), 0, runs)
    cp = paths.checkpoint
    (cp / "commits").mkdir(parents=True)
    (cp / "offsets").mkdir()
    (cp / "commits" / "5").write_text("v1\n{}\n")
    (cp / "offsets" / "5").write_text(
        'v1\n{}\n' + json.dumps({"reservoirVersion": 5, "index": -1,
                                 "isStartingVersion": False}) + "\n")
    (paths.data / "status").mkdir()
    if protected:
        protect(paths)
    return paths


class World:
    def __init__(self, state: State = Q, running: bool = False, job_exit: int = 0) -> None:
        self.state, self.running, self.job_exit = state, running, job_exit
        self.calls: list[str] = []
        self.on_job: Any = None
        self.held_during_job: list[str | None] = []
        self.paths: mr.Paths | None = None
        self.allowed: list[str | None] = []

    def ops(self) -> mr.Ops:
        def job(op: str, tables: Sequence[str], lake_: str, token: str,
                allowed: str | None = None) -> tuple[int, str]:
            self.calls.append(f"{op} {','.join(tables)} {lake_}")
            self.allowed.append(allowed)
            if self.paths is not None:
                h = lease.read(self.paths.gold_lease)
                self.held_during_job.append(h.holder if h else None)
            if self.on_job:
                self.on_job(op)
            line = json.dumps({"msg": "maintenance done", "status": "ok"})
            return (self.job_exit if op != "check-versions" else 0), "noise\n" + line + "\n"

        return mr.Ops(lambda: self.running, lambda: False, job, lambda: self.state,
                      lambda: NOW)


def test_optimize_takes_both_leases_runs_checks_and_releases(tmp_path: Path) -> None:
    paths, w = lake(tmp_path), World()
    w.paths = paths
    rep = mr.run("optimize", ["silver"], w.ops(), paths, token="mt-t")
    assert rep.exit_code == 0, rep
    assert w.calls == ["optimize silver /data/lake", "check-versions silver /data/lake"]
    assert w.held_during_job == ["mt-t", "mt-t"]
    assert rep.leases == "released" and not paths.writer_lease.exists()
    assert not paths.gold_lease.exists()
    assert rep.preconditions["cuts"]["newest"] == (3, 1, 1, 0)


@pytest.mark.parametrize("case,match", [
    ("job running", "is running"),
    ("in flight", "not quiescent"),
    ("bronze ahead", "not caught up: bronze"),
    ("data after cut", "data written after"),
    ("gold incomplete", "incomplete runs"),
])
def test_refusals_write_nothing_and_leave_no_lease(tmp_path: Path, case: str,
                                                   match: str) -> None:
    paths = lake(tmp_path, bronze_newest=5 if case == "bronze ahead" else 4,
                 extra_silver=case == "data after cut",
                 gold_started_only=case == "gold incomplete")
    w = World(State("q-1", 6, 5, 6) if case == "in flight" else Q,
              running=case == "job running")
    rep = mr.run("optimize", ["silver"], w.ops(), paths, token="mt-t")
    assert rep.exit_code == 2 and match in (rep.refused or ""), rep.refused
    assert w.calls == [] and not paths.writer_lease.exists() and not paths.gold_lease.exists()


@pytest.mark.parametrize("op", ["optimize", "vacuum"])
def test_optimize_and_vacuum_refuse_an_unprotected_table_before_any_lease(
        tmp_path: Path, op: str) -> None:
    paths, w = lake(tmp_path), World()
    protect(paths, ["silver"], value="true")
    protect(paths, ["control"], value=None)
    rep = mr.run(op, ["silver", "control"], w.ops(), paths, token="mt-t")
    assert rep.exit_code == 2, rep
    assert f"make {op} refuses to start" in (rep.refused or "")
    assert "control: delta.enableExpiredLogCleanup is not set" in (rep.refused or "")
    assert "silver: delta.enableExpiredLogCleanup is 'true'" in (rep.refused or "")
    assert w.calls == [] and not paths.writer_lease.exists() and not paths.gold_lease.exists()
    # on a copy too: the check reads the lake it works on
    copy = paths.data / "backup" / "x" / "lake"
    copy.parent.mkdir(parents=True)
    shutil.copytree(paths.lake, copy)
    rep = mr.run("optimize", ["silver"], w.ops(), paths, lake=copy, token="mt-t")
    assert rep.exit_code == 2 and "silver: delta" in (rep.refused or "") and w.calls == []


def test_vacuum_dry_does_not_check_the_property(tmp_path: Path) -> None:
    paths = lake(tmp_path, protected=False)
    rep = mr.run("vacuum-dry", ["control"], World().ops(), paths, token="mt-t")
    assert rep.refused is None, rep.refused


def test_a_lease_held_by_a_replay_or_gold_refuses_and_is_kept(tmp_path: Path) -> None:
    paths, w = lake(tmp_path), World()
    lease.acquire(paths.gold_lease, "gold-7")
    rep = mr.run("optimize", ["silver"], w.ops(), paths, token="mt-t")
    assert rep.exit_code == 2 and "gold-7" in (rep.refused or "")
    assert lease.read(paths.gold_lease).holder == "gold-7"
    assert not paths.writer_lease.exists()          # the one it took is released again


def test_a_failed_check_keeps_the_leases(tmp_path: Path) -> None:
    paths, w = lake(tmp_path), World()

    def write_data(op: str) -> None:                 # "OPTIMIZE" that appends rows
        if op == "optimize":
            commit(paths.table("silver"), 4, [{"event_id": "x"}], op="OPTIMIZE")

    w.on_job = write_data
    rep = mr.run("optimize", ["silver"], w.ops(), paths, token="mt-t")
    assert rep.exit_code == 1 and "changed data" in rep.problems[0]
    assert lease.read(paths.writer_lease).holder == "mt-t"
    assert w.calls == ["optimize silver /data/lake"]          # no check-versions after it


def test_vacuum_dry_needs_gold_at_the_newest_cut_but_not_cuts_after_optimize(
        tmp_path: Path) -> None:
    rep = mr.run("vacuum-dry", ["control"], World().ops(),
                 lake(tmp_path / "a", gold_cut={**CUT, "silver_version": 2}), token="mt-t")
    assert rep.exit_code == 2 and "make gold" in (rep.refused or "")
    # an OPTIMIZE after every pinned cut no longer refuses: rule #6 reads the files instead
    paths = lake(tmp_path / "b", optimize_silver_at=4)
    rep = mr.run("vacuum-dry", ["control"], World().ops(), paths, token="mt-t")
    assert rep.exit_code == 0, rep.refused
    assert rep.preconditions["pinned"]["silver"] == {"control": 3, "replay": 0, "gold": 3}
    assert rep.checks["rule6"] == {"checked": True, "tables": {}, "conflicts": []}


def test_vacuum_dry_compares_and_saves_the_list(tmp_path: Path) -> None:
    paths, w = lake(tmp_path), World()
    ctl = paths.table("control")
    orphan(ctl, "o1.parquet", 0, 9)

    def job(op: str, tables: Sequence[str], lake_: str, token: str) -> tuple[int, str]:
        rec = {"msg": "maintenance table", "table": "control", "files": ["o1.parquet"]}
        return 0, json.dumps(rec) + "\n"

    ops = w.ops()
    ops.run_job = job
    rep = mr.run("vacuum-dry", ["control"], ops, paths, token="mt-t")
    assert rep.exit_code == 0, rep.problems
    t = rep.checks["tables"]["control"]
    assert (t["files"], t["eligible"], t["dry_run_equals_independent"]) == (1, True, True)
    saved = json.loads(Path(rep.saved or "").read_text())
    assert saved["tables"]["control"]["paths"] == ["o1.parquet"]
    assert saved["saved_at"] == datetime.fromtimestamp(NOW, UTC).isoformat()    # the 24 h rule
    # a file Delta lists that the independent list does not have: a problem, exit 1
    orphan(ctl, "o2.parquet", 0, 1)

    def job2(op: str, tables: Sequence[str], lake_: str, token: str) -> tuple[int, str]:
        rec = {"msg": "maintenance table", "table": "control",
               "files": ["o1.parquet", "o2.parquet"]}
        return 0, json.dumps(rec) + "\n"

    ops.run_job = job2
    rep = mr.run("vacuum-dry", ["control"], ops, paths, token="mt-t2")
    assert rep.exit_code == 1 and rep.problems == ["control: dry run only: o2.parquet"]


# --- rule #6: no file a pinned cut reads is vacuumed (D3.11, owner decision 1) ---------------

def test_rule6_pinned_versions_per_cut_table() -> None:
    cuts = {"control": (3, 1, 1, 0), "replay": (0, 0, 0, 0), "gold": None}
    assert mr.pinned_versions(cuts) == {
        "silver": {"control": 3, "replay": 0}, "late": {"control": 1, "replay": 0},
        "dlq": {"control": 1, "replay": 0}, "resolutions": {"control": 0, "replay": 0}}


def test_rule6_reads_each_pinned_version_of_the_table(tmp_path: Path) -> None:
    t = tmp_path / "t"
    commit(t, 0, [{"x": 1}], name="a.parquet")
    commit(t, 1, [{"x": 2}], name="b.parquet")
    commit(t, 2, [{"x": 1}], op="OPTIMIZE", data_change=False, name="c.parquet",
           remove="a.parquet")
    listed = ["a.parquet", "o.parquet"]                  # o: an orphan, in no version
    assert mr.pinned_conflicts(t, {"replay": 0, "control": 1, "gold": 2}, listed) == {
        "control v1": ["a.parquet"], "replay v0": ["a.parquet"]}
    assert mr.pinned_conflicts(t, {"gold": 2}, listed) == {}    # after the OPTIMIZE
    with pytest.raises(ValueError, match="newer than"):
        mr.pinned_conflicts(t, {"gold": 3}, listed)
    (t / "_delta_log" / f"{0:020d}.json").unlink()               # Delta's log cleanup
    with pytest.raises(ValueError, match="commit 0"):
        mr.pinned_conflicts(t, {"gold": 2}, listed)


def _silver_v0_file_optimized_away(paths: mr.Paths) -> str:
    """Silver v4: an OPTIMIZE 9 days ago removed v0's file. Every pinned cut still lists it
    (control and gold read v3, the replay v0)."""
    gone = "part-00000.parquet"
    commit(paths.table("silver"), 4, [{"event_id": "o"}], op="OPTIMIZE", data_change=False,
           name="c.parquet", remove=gone, removed_at=NOW - 9 * DAY)
    return gone


def test_rule6_the_dry_run_reports_a_pinned_file_and_the_vacuum_refuses(
        tmp_path: Path) -> None:
    paths, w = lake(tmp_path), World()
    gone = _silver_v0_file_optimized_away(paths)

    def job(op: str, tables: Sequence[str], lake_: str, token: str) -> tuple[int, str]:
        w.calls.append(op)
        rec = {"msg": "maintenance table", "table": "silver", "files": [gone]}
        return 0, json.dumps(rec) + "\n"

    ops = w.ops()
    ops.run_job = job
    rep = mr.run("vacuum-dry", ["silver"], ops, paths, token="mt-t")
    assert rep.exit_code == 0, rep.problems                     # reported, not a failure
    assert rep.checks["rule6"]["conflicts"] == [
        f"silver: {who}: ['{gone}']" for who in ("control v3", "gold v3", "replay v0")]
    assert rep.checks["tables"]["silver"]["eligible"] is False          # a removed file
    saved = json.loads(Path(rep.saved or "").read_text())
    assert saved["rule6"]["tables"]["silver"]["conflicts"]["replay v0"] == [gone]
    # the real VACUUM refuses before the copy and the job, even with the list "approved"
    w.calls.clear()
    approved = {"saved_at": SAVED, "tables": {"silver": {"eligible": True, "paths": [gone]}}}
    rep = mr.run("vacuum", ["silver"], ops, paths, approved=approved, backup_label="pre-v",
                 token="mt-t")
    assert rep.exit_code == 2 and "rule #6" in (rep.refused or "") and gone in rep.refused
    assert w.calls == [] and rep.backup is None and not (paths.data / "backup").exists()
    assert not paths.writer_lease.exists() and not paths.gold_lease.exists()
    # a file that aged since the dry run (not in the approved list) refuses too
    approved = {"saved_at": SAVED, "tables": {"silver": {"eligible": True, "paths": []}}}
    rep = mr.run("vacuum", ["silver"], ops, paths, approved=approved, token="mt-t")
    assert rep.exit_code == 2 and gone in (rep.refused or "") and w.calls == []


def test_rule6_orphans_of_a_cut_table_pass_and_the_vacuum_runs(tmp_path: Path) -> None:
    paths, w = lake(tmp_path), World()
    late = paths.table("late")
    orphan(late, "o1.parquet", 0, 9)
    approved = {"saved_at": SAVED,
                "tables": {"late": {"eligible": True, "paths": ["o1.parquet"]}}}

    def vacuum(op: str) -> None:
        if op == "vacuum":
            (late / "o1.parquet").unlink()
            commit(late, 2, None, op="VACUUM START")
            commit(late, 3, None, op="VACUUM END")

    w.on_job = vacuum
    rep = mr.run("vacuum", ["late"], w.ops(), paths, approved=approved, token="mt-t")
    assert rep.exit_code == 0, (rep.refused, rep.problems)
    assert rep.preconditions["rule6"]["late"] == {
        "listed": 1, "cut_table": True, "conflicts": {},
        "pinned_versions": {"control": 1, "replay": 0, "gold": 1}}


def test_rule6_a_copy_refuses_the_real_vacuum_and_its_dry_run_says_unchecked(
        tmp_path: Path) -> None:
    paths, w = lake(tmp_path), World()
    copy = paths.data / "backup" / "x" / "lake"
    (copy / "_control" / "silver_batches").mkdir(parents=True)
    approved = {"saved_at": SAVED, "tables": {"control": {"eligible": True, "paths": []}}}
    rep = mr.run("vacuum", ["control"], w.ops(), paths, lake=copy, approved=approved,
                 token="mt-t")
    assert rep.exit_code == 2 and "live lake only" in (rep.refused or "") and w.calls == []
    rep = mr.run("vacuum-dry", ["control"], w.ops(), paths, lake=copy, token="mt-t")
    assert rep.exit_code == 0 and rep.checks["rule6"]["checked"] is False


def test_vacuum_needs_an_approved_eligible_list(tmp_path: Path) -> None:
    paths = lake(tmp_path)
    rep = mr.run("vacuum", ["control"], World().ops(), paths, token="mt-t")
    assert rep.exit_code == 2 and "approved" in (rep.refused or "")
    approved = {"saved_at": SAVED, "tables": {"control": {"eligible": False, "paths": []}}}
    rep = mr.run("vacuum", ["control"], World().ops(), paths, approved=approved, token="mt-t")
    assert rep.exit_code == 2 and "not eligible" in (rep.refused or "")


def test_vacuum_deletes_exactly_the_approved_files(tmp_path: Path) -> None:
    paths, w = lake(tmp_path), World()
    ctl = paths.table("control")
    orphan(ctl, "o1.parquet", 0, 9)
    approved = {"saved_at": SAVED,
                "tables": {"control": {"eligible": True, "paths": ["o1.parquet"]}}}

    def vacuum(op: str) -> None:
        if op == "vacuum":
            (ctl / "o1.parquet").unlink()
            commit(ctl, 1, None, op="VACUUM START")
            commit(ctl, 2, None, op="VACUUM END")

    w.on_job = vacuum
    rep = mr.run("vacuum", ["control"], w.ops(), paths, approved=approved, token="mt-t")
    assert rep.exit_code == 0, rep.problems
    assert rep.checks["control"]["deleted"] == 1 and rep.leases == "released"
    assert w.calls[-1].startswith("check-versions control")


def test_vacuum_that_deleted_a_listed_file_fails(tmp_path: Path) -> None:
    paths, w = lake(tmp_path), World()
    ctl = paths.table("control")
    approved = {"saved_at": SAVED, "tables": {"control": {"eligible": True, "paths": []}}}

    def vacuum(op: str) -> None:
        (ctl / "part-00000.parquet").unlink()
        commit(ctl, 1, None, op="VACUUM START")
        commit(ctl, 2, None, op="VACUUM END")

    w.on_job = vacuum
    rep = mr.run("vacuum", ["control"], w.ops(), paths, approved=approved, token="mt-t")
    assert rep.exit_code == 1
    assert any("neither approved" in p for p in rep.problems)
    assert any("files a version lists are gone" in p for p in rep.problems)


def test_a_copy_needs_no_lease_and_never_the_live_lake(tmp_path: Path) -> None:
    paths, w = lake(tmp_path), World(running=True)       # job running: fine for a copy
    copy = paths.data / "backup" / "x" / "lake"
    (copy / "silver" / "game_events").mkdir(parents=True)
    rep = mr.run("optimize", ["silver"], w.ops(), paths, lake=copy, token="mt-t")
    assert w.calls[0] == "optimize silver /data/backup/x/lake" and rep.leases == "not taken"
    rep = mr.run("optimize", ["silver"], w.ops(), paths, lake=paths.lake, token="mt-t")
    assert rep.exit_code == 2 and "not the live lake" in (rep.refused or "")
    rep = mr.run("optimize", ["silver"], w.ops(), paths, lake=tmp_path, token="mt-t")
    assert rep.exit_code == 2


def test_backup_copies_with_times_and_hashes(tmp_path: Path) -> None:
    paths = lake(tmp_path)
    lease.acquire(paths.writer_lease, "mt-t")
    orphan(paths.table("control"), "old.parquet", 0, 9)
    when = mr.datetime(2026, 12, 11, 12, 0, tzinfo=mr.UTC)
    out = mr.backup(paths, "pre-x", now=when)
    dest = Path(out["path"])
    assert dest.name == "20261211T120000Z-pre-x"
    assert (dest / "lake" / "_control" / "silver_batches" / "old.parquet").stat().st_mtime \
        == pytest.approx(NOW - 9 * DAY)
    assert not list(dest.rglob("*.lease"))
    assert "_control/silver_batches/old.parquet" in (dest / "lake.sha256").read_text()
    with pytest.raises(mr.Refused, match="exists"):
        mr.backup(paths, "pre-x", now=when)


def test_a_stale_maintenance_lease_is_taken_over(tmp_path: Path) -> None:
    import socket
    import subprocess
    import sys

    paths, w = lake(tmp_path), World()
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    proc.wait()
    for p in (paths.writer_lease, paths.gold_lease):
        p.write_text(json.dumps({"holder": "mt-optimize-old", "started_at": "x",
                                 "host": socket.gethostname(), "pid": proc.pid}))
    rep = mr.run("optimize", ["silver"], w.ops(), paths, token="mt-t")
    assert rep.exit_code == 0, rep.refused
    assert len(rep.takeovers) == 2 and all(Path(t["kept_as"]).exists() for t in rep.takeovers)


def test_job_lines() -> None:
    out = 'x\n{"msg": "maintenance table", "table": "a"}\n{"msg": "other"}\n[1]\n'
    assert mr.job_lines(out) == [{"msg": "maintenance table", "table": "a"}]



def test_backup_op_copies_under_both_leases_and_runs_no_job(tmp_path: Path) -> None:
    paths, w = lake(tmp_path), World()
    rep = mr.run("backup", [], w.ops(), paths, backup_label="pre-optimize", token="mt-t")
    assert rep.exit_code == 0 and w.calls == [] and rep.leases == "released"
    assert rep.backup is not None and Path(rep.backup["path"]).name.endswith("-pre-optimize")
    assert (Path(rep.backup["path"]) / "checkpoints" / "silver" / "offsets" / "5").exists()
    rep = mr.run("backup", [], w.ops(), paths, token="mt-t")
    assert rep.exit_code == 2 and not paths.writer_lease.exists()
    rep = mr.run("backup", [], World(running=True).ops(), paths, backup_label="x",
                 token="mt-t")
    assert rep.exit_code == 2 and rep.backup is None


def test_an_existing_backup_folder_refuses_and_releases_the_leases(tmp_path: Path) -> None:
    paths = lake(tmp_path)
    rep = mr.run("backup", [], World().ops(), paths, backup_label="b", token="mt-t")
    (paths.data / "backup" / "again-b").mkdir()
    import unittest.mock as um

    with um.patch.object(mr, "backup", side_effect=mr.Refused("backup folder exists")):
        rep = mr.run("backup", [], World().ops(), paths, backup_label="b", token="mt-t")
    assert rep.exit_code == 2 and not paths.writer_lease.exists()
    assert not paths.gold_lease.exists()


# --- the real VACUUM's checked list and the 24-hour rule (owner, 2026-12-16) ----------------

def _hours_ago(h: float) -> str:
    return datetime.fromtimestamp(NOW - h * 3600, UTC).isoformat()


@pytest.mark.parametrize("saved_at,match", [
    (None, "no saved_at"),
    ("not a time", "no saved_at"),
    (_hours_ago(24.5), "24.5 hours old"),
    (_hours_ago(-0.5), "in the future"),
])
def test_vacuum_refuses_an_approved_list_older_than_24_hours(tmp_path: Path, saved_at: Any,
                                                             match: str) -> None:
    paths, w = lake(tmp_path), World()
    approved: dict[str, Any] = {"tables": {"control": {"eligible": True, "paths": []}}}
    if saved_at is not None:
        approved["saved_at"] = saved_at
    rep = mr.run("vacuum", ["control"], w.ops(), paths, approved=approved, token="mt-t")
    assert rep.exit_code == 2 and match in (rep.refused or ""), rep.refused
    assert w.calls == [] and not paths.writer_lease.exists() and not paths.gold_lease.exists()
    # 23.9 hours old passes this rule (and stops at the next one here)
    approved = {"saved_at": _hours_ago(23.9),
                "tables": {"control": {"eligible": False, "paths": []}}}
    rep = mr.run("vacuum", ["control"], w.ops(), paths, approved=approved, token="mt-t")
    assert rep.exit_code == 2 and "not eligible" in (rep.refused or ""), rep.refused


def test_the_checked_list_allows_approved_files_and_aged_orphans_with_0_rows_only(
        tmp_path: Path) -> None:
    paths = lake(tmp_path)
    ctl = paths.table("control")
    orphan(ctl, "o-approved.parquet", 0, 9)
    orphan(ctl, "o-aged.parquet", 0, 7.5)            # aged past 7 days since the dry run
    orphan(ctl, "o-soon.parquet", 0, 7 - 0.5 / 24)   # ages within the next hour
    orphan(ctl, "o-young.parquet", 0, 5)             # not within the hour: not in the list
    approved = {"tables": {"control": {"eligible": True, "paths": ["o-approved.parquet"]}}}
    got = mr.vacuum_allowed(paths, ["control"], approved, NOW)
    assert got == {"valid_until": NOW + 3600, "tables": {"control": {
        "paths": ["o-aged.parquet", "o-approved.parquet", "o-soon.parquet"],
        "aged_orphans": ["o-aged.parquet", "o-soon.parquet"]}}}
    # an aged orphan with rows: refused, named
    orphan(ctl, "o-rows.parquet", 3, 8)
    with pytest.raises(mr.Refused, match="orphan with 3 rows o-rows.parquet"):
        mr.vacuum_allowed(paths, ["control"], approved, NOW)
    (ctl / "o-rows.parquet").unlink()
    # a removed file: never, even when the approved list names it (Q3 A)
    commit(ctl, 1, [{"silver_query_id": "q-1", "batch_id": 6, **CUT}], name="new.parquet",
           remove="part-00000.parquet", removed_at=NOW - 8 * DAY)
    approved["tables"]["control"]["paths"].append("part-00000.parquet")
    with pytest.raises(mr.Refused, match="removed file part-00000.parquet"):
        mr.vacuum_allowed(paths, ["control"], approved, NOW)


def test_an_unreadable_orphan_is_never_an_orphan_with_0_rows(tmp_path: Path) -> None:
    """D4.7 (S7.3): a footer that does not read may hide rows. The independent list marks
    it, the comparison flags it, and the checked list refuses it unless it is approved."""
    paths = lake(tmp_path)
    ctl = paths.table("control")
    (ctl / "o-cut.parquet").write_bytes(b"")
    os.utime(ctl / "o-cut.parquet", (NOW - 8 * DAY, NOW - 8 * DAY))
    ind = fc.vacuum_candidates(ctl, NOW, 168)
    e = {x["path"]: x for x in ind["files"]}["o-cut.parquet"]
    assert (e["kind"], e["rows"], e["unreadable"]) == ("orphan", None, True)
    assert fc.compare_vacuum_lists(["o-cut.parquet"], ind) == [
        "unreadable orphan (it may have held rows): o-cut.parquet"]
    approved = {"tables": {"control": {"eligible": True, "paths": []}}}
    with pytest.raises(mr.Refused, match="unreadable orphan o-cut.parquet"):
        mr.vacuum_allowed(paths, ["control"], approved, NOW)
    readable = {x["path"]: x for x in fc.vacuum_candidates(ctl, NOW, 168)["files"]
                if x["path"] != "o-cut.parquet"}
    assert all(x.get("unreadable") is False for x in readable.values() if x["kind"] == "orphan")


def test_the_checked_list_refuses_a_removed_file_that_ages_within_the_hour(
        tmp_path: Path) -> None:
    paths = lake(tmp_path)
    ctl = paths.table("control")
    commit(ctl, 1, [{"silver_query_id": "q-1", "batch_id": 6, **CUT}], name="new.parquet",
           remove="part-00000.parquet", removed_at=NOW - 7 * DAY + 1800)   # in 30 min
    approved = {"tables": {"control": {"eligible": True, "paths": []}}}
    assert fc.vacuum_candidates(ctl, NOW, 168)["files"] == []               # not yet
    with pytest.raises(mr.Refused, match="removed file part-00000.parquet"):
        mr.vacuum_allowed(paths, ["control"], approved, NOW)


def test_the_real_vacuum_hands_the_job_its_checked_list_and_checks_against_it(
        tmp_path: Path) -> None:
    paths, w = lake(tmp_path), World()
    ctl = paths.table("control")
    orphan(ctl, "o1.parquet", 0, 9)
    orphan(ctl, "o2.parquet", 0, 7.5)                # aged since the dry run, 0 rows
    orphan(ctl, "o3.parquet", 0, 2)                  # young: a VACUUM must not delete it
    approved = {"saved_at": SAVED,
                "tables": {"control": {"eligible": True, "paths": ["o1.parquet"]}}}
    seen: list[dict[str, Any]] = []
    extra: list[str] = []

    def job(op: str, tables: Sequence[str], lake_: str, token: str,
            allowed: str | None = None) -> tuple[int, str]:
        w.calls.append(op)
        if op != "vacuum":
            return 0, ""
        assert allowed is not None and allowed.startswith("/data/status/")
        seen.append(json.loads((paths.data / allowed[len("/data/"):]).read_text()))
        for f in ["o1.parquet", "o2.parquet", *extra]:
            (ctl / f).unlink()
        commit(ctl, len(seen) * 2 - 1, None, op="VACUUM START")      # v1, v2; then v3, v4
        commit(ctl, len(seen) * 2, None, op="VACUUM END")
        rec = {"msg": "maintenance table", "table": "control",
               "dry_run_before": ["o1.parquet", "o2.parquet"]}
        return 0, json.dumps(rec) + "\n"

    ops = w.ops()
    ops.run_job = job
    rep = mr.run("vacuum", ["control"], ops, paths, approved=approved, token="mt-t")
    assert rep.exit_code == 0, (rep.refused, rep.problems)
    assert seen == [{"token": "mt-t", "valid_until": NOW + 3600,
                     "tables": {"control": ["o1.parquet", "o2.parquet"]}}]
    assert rep.preconditions["approved_age_hours"] == 1.0
    assert rep.preconditions["checked_list"]["aged_orphans"] == {"control": ["o2.parquet"]}
    c = rep.checks["control"]
    assert (c["deleted"], c["aged_since_dry_run"], c["dry_run_before_vacuum"]) == (
        2, ["o2.parquet"], 2)
    # a VACUUM that deleted a file outside the checked list: a problem, leases kept
    orphan(ctl, "o4.parquet", 0, 9)
    approved["tables"]["control"]["paths"] = ["o4.parquet"]
    for f in ("o1.parquet", "o2.parquet"):
        orphan(ctl, f, 0, 9)
    extra.extend(["o4.parquet", "o3.parquet"])
    rep = mr.run("vacuum", ["control"], ops, paths, approved=approved, token="mt-t2")
    assert rep.exit_code == 1
    assert rep.problems == ["control: deleted but neither approved nor an aged orphan with "
                            "0 rows in the checked list: ['o3.parquet']"], rep.problems
    assert lease.read(paths.writer_lease).holder == "mt-t2"


def test_a_job_refusal_is_reported_with_its_reason(tmp_path: Path) -> None:
    paths, w = lake(tmp_path), World()
    approved = {"saved_at": SAVED, "tables": {"control": {"eligible": True, "paths": []}}}

    def job(op: str, tables: Sequence[str], lake_: str, token: str,
            allowed: str | None = None) -> tuple[int, str]:
        rec = {"msg": "maintenance refused", "error": "Delta's DRY RUN lists 1 files ..."}
        return 2, json.dumps(rec) + "\n"

    ops = w.ops()
    ops.run_job = job
    rep = mr.run("vacuum", ["control"], ops, paths, approved=approved, token="mt-t")
    assert rep.exit_code == 1 and rep.problems == [
        "the maintenance job exited 2: [\"Delta's DRY RUN lists 1 files ...\"]"]


# --- the job's side: Delta's DRY RUN right before the VACUUMs (no Spark) ---------------------

def test_the_job_reads_its_checked_list(tmp_path: Path) -> None:
    f = tmp_path / "allowed.json"
    with pytest.raises(m.Refused, match="needs --allowed"):
        m.load_allowed(None, "mt-t", ["control"])
    f.write_text("{")
    with pytest.raises(m.Refused, match="does not read"):
        m.load_allowed(str(f), "mt-t", ["control"])
    f.write_text(json.dumps({"token": "mt-x", "valid_until": NOW, "tables": {"control": []}}))
    with pytest.raises(m.Refused, match="not 'mt-t'"):
        m.load_allowed(str(f), "mt-t", ["control"])
    with pytest.raises(m.Refused, match=r"no list for \['late'\]"):
        m.load_allowed(str(f), "mt-x", ["control", "late"])
    f.write_text(json.dumps({"token": "mt-t", "valid_until": NOW,
                             "tables": {"control": ["a.parquet"]}}))
    assert m.load_allowed(str(f), "mt-t", ["control"]) == ({"control": {"a.parquet"}}, NOW)
    # without --allowed the job refuses before Spark starts (a copy: no lease needed)
    assert m.main(["--op", "vacuum", "--tables", "control", "--lake", str(tmp_path)]) == 2


def test_the_job_refuses_a_dry_run_file_outside_its_checked_list(
        monkeypatch: pytest.MonkeyPatch) -> None:
    lists = {"control": ["a.parquet", "b.parquet"], "late": ["c.parquet"]}
    monkeypatch.setattr(m, "run_table", lambda spark, op, name, table, h: (
        {"table": name, "files": lists[name]} if op == "vacuum-dry" else pytest.fail(op)))
    ok = {"control": {"a.parquet", "b.parquet"}, "late": {"c.parquet", "d.parquet"}}
    assert m.dry_run_before_vacuum(None, ["control", "late"], "/lake", 168, ok, NOW,
                                   clock=lambda: NOW) == lists
    short = {**ok, "control": {"a.parquet"}}
    with pytest.raises(m.Refused, match=r"lists 1 files .*'control: b.parquet'"):
        m.dry_run_before_vacuum(None, ["control", "late"], "/lake", 168, short, NOW,
                                clock=lambda: NOW)
    with pytest.raises(m.Refused, match="valid_until passed"):
        m.dry_run_before_vacuum(None, ["control", "late"], "/lake", 168, ok, NOW,
                                clock=lambda: NOW + 1)
    assert m.not_allowed(lists, short) == ["control: b.parquet"]


# --- the time limit (10b.0, D10.5) -----------------------------------------------------------

@pytest.mark.parametrize(("op", "ends_at"), [("optimize", "check-versions"),
                                             ("vacuum-dry", "vacuum-dry")])
def test_a_check_that_only_reads_is_ended_and_gives_the_leases_back(
        tmp_path: Path, op: str, ends_at: str) -> None:
    paths, w = lake(tmp_path), World()
    ops = w.ops()
    done = ops.run_job

    def job(name: str, *args: Any, **kw: Any) -> tuple[int, str]:
        return (mr.TIMED_OUT, "") if name == ends_at else done(name, *args, **kw)

    ops.run_job = job
    rep = mr.run(op, ["silver"], ops, paths, token="mt-t")
    assert rep.exit_code == mr.EXIT_FAILED and "not done in time" in rep.problems[0]
    assert rep.leases == "released"
    assert lease.read(paths.writer_lease) is None and lease.read(paths.gold_lease) is None


@pytest.mark.parametrize("op", ["optimize", "vacuum", "log-protect", "vacuum-dry",
                                "check-versions"])
def test_only_a_job_that_writes_nothing_is_stopped_after_its_time(
        monkeypatch: pytest.MonkeyPatch, op: str) -> None:
    from e2e import docker_ops as d

    stopped: list[str] = []

    def too_slow(*_args: Any, **_kw: Any) -> d.Result:
        raise d.TimedOut("timed out after 3600s")

    monkeypatch.setattr(d, "run_maintenance_job", too_slow)
    monkeypatch.setattr(d, "stop_maintenance_job", lambda token: stopped.append(token) or True)
    job = mr.docker_ops(mr.Paths()).run_job
    if op in ("vacuum-dry", "check-versions"):
        assert job(op, ["silver"], "/data/lake", "mt-t") == (mr.TIMED_OUT, "")
        assert stopped == ["mt-t"]
    else:
        with pytest.raises(d.CommandError):
            job(op, ["silver"], "/data/lake", "mt-t")
        assert stopped == []


def test_the_leases_stay_if_the_container_does_not_stop(monkeypatch: pytest.MonkeyPatch) -> None:
    from e2e import docker_ops as d

    def raises(exc: Exception) -> Any:
        def f(*_args: Any, **_kw: Any) -> Any:
            raise exc
        return f

    monkeypatch.setattr(d, "run_maintenance_job", raises(d.TimedOut("timed out")))
    monkeypatch.setattr(d, "stop_maintenance_job", raises(d.CommandError("does not stop")))
    with pytest.raises(d.CommandError, match="does not stop"):
        mr.docker_ops(mr.Paths()).run_job("check-versions", ["silver"], "/data/lake", "mt-t")
