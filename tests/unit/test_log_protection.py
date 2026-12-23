"""Phase 4 slice 1 (plan 5.8): `streaming.log_protection` on synthetic Delta logs, and the
`make log-protect` / `make log-check` wrapper on the fake lake of test_maintenance_run.py:
one ALTER per table, its checks, the re-run after a kill (C3), whose leases it may take
over (M4), what "caught up" accepts (M3), and a copy's paths (M1, M2)."""

from __future__ import annotations

import json
import socket
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

from e2e import maintenance_run as mr
from streaming import lease
from streaming import log_protection as lp
from streaming import maintenance as m
from tests.unit.test_maintenance_run import World, commit, lake, protect

PROP = lp.PROPERTY


# --- synthetic logs ---------------------------------------------------------------------------

def meta(table_id: str = "id-1", **conf: str) -> dict[str, Any]:
    return {"id": table_id, "format": {"provider": "parquet", "options": {}},
            "schemaString": '{"type":"struct","fields":[]}', "partitionColumns": [],
            "configuration": {"delta.appendOnly": "true", **conf}, "createdTime": 1}


def write(t: Path, v: int, actions: list[dict[str, Any]]) -> None:
    (t / "_delta_log").mkdir(parents=True, exist_ok=True)
    (t / "_delta_log" / f"{v:020d}.json").write_text(
        "".join(json.dumps(a) + "\n" for a in actions))


def alter(t: Path, *, conf: dict[str, str] | None = None, op: str = lp.OPERATION,
          extra: list[dict[str, Any]] | None = None, **meta_changes: Any) -> int:
    """Append what Delta writes for the ALTER: commitInfo + metaData with the property."""
    v = lp.log_versions(t)[-1]
    new = json.loads(json.dumps(lp.metadata_at(t, v)[1]))
    new["configuration"] = {**new.get("configuration", {}), PROP: "false", **(conf or {})}
    new.update(meta_changes)
    write(t, v + 1, [{"commitInfo": {"operation": op}}, {"metaData": new}, *(extra or [])])
    return v + 1


def add_metadata(paths: mr.Paths) -> None:
    """The fake lake's tables get a metaData action in version 0 (as real ones have), and
    the two gold result tables exist."""
    for name in mr.TABLES:
        t = paths.table(name)
        if not (t / "_delta_log").is_dir():
            commit(t, 0, [{"x": 1}])
        f = t / "_delta_log" / f"{0:020d}.json"
        acts = [json.loads(line) for line in f.read_text().splitlines() if line.strip()]
        acts.insert(1, {"metaData": meta(f"id-{name}")})
        f.write_text("".join(json.dumps(a) + "\n" for a in acts))


def protect_lake(tmp_path: Path, **kw: Any) -> mr.Paths:
    paths = lake(tmp_path, protected=False, **kw)       # the tables log-protect will ALTER
    add_metadata(paths)
    return paths


def dead_pid() -> int:
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    proc.wait()
    return proc.pid


def stale(paths: mr.Paths, holder: str) -> None:
    for p in (paths.writer_lease, paths.gold_lease):
        p.write_text(json.dumps({"holder": holder, "started_at": "x",
                                 "host": socket.gethostname(), "pid": dead_pid()}))


class Job:
    """The fake spark-batch job: ALTERs each named table (or does `bad` to one of them)."""

    def __init__(self, paths: mr.Paths, bad: dict[str, dict[str, Any]] | None = None,
                 exit_code: int = 0) -> None:
        self.paths, self.bad, self.exit_code = paths, bad or {}, exit_code
        self.calls: list[tuple[str, list[str], str]] = []

    def __call__(self, op: str, tables: Sequence[str], lake_: str, token: str,
                 allowed: str | None = None) -> tuple[int, str]:
        self.calls.append((op, list(tables), lake_))
        for t in tables:
            alter(self.paths.table(t), **self.bad.get(t, {}))
        return self.exit_code, json.dumps({"msg": "maintenance done", "status": "ok"}) + "\n"


def ops_with(job: Job) -> mr.Ops:
    ops = World().ops()
    ops.run_job = job
    return ops


# --- streaming.log_protection ----------------------------------------------------------------

def test_completeness_problem() -> None:
    assert lp.completeness_problem([0, 1, 2]) is None
    assert "no JSON commit" in (lp.completeness_problem([]) or "")
    assert "commit 0 is missing" in (lp.completeness_problem([1, 2]) or "")
    assert "1 version(s) missing between 0 and 2: [1]" in (lp.completeness_problem([0, 2]) or "")


def test_properties_come_from_the_newest_metadata_in_the_json_log(tmp_path: Path) -> None:
    t = tmp_path / "t"
    write(t, 0, [{"commitInfo": {"operation": "CREATE TABLE"}}, {"metaData": meta()}])
    write(t, 1, [{"commitInfo": {"operation": "WRITE"}}, {"add": {"path": "a"}}])
    assert lp.table_properties(t) == {"delta.appendOnly": "true"}
    assert not lp.is_protected(t)
    assert lp.metadata_at(t, 1)[0] == 0
    assert alter(t) == 2
    assert lp.is_protected(t) and lp.metadata_at(t, 2)[0] == 2
    assert lp.protect_commits(t) == [2]
    with pytest.raises(lp.LogProtectionError, match="no JSON commit"):
        lp.table_properties(tmp_path / "none")


def test_a_log_without_its_metadata_commit_cannot_say_it_is_protected(tmp_path: Path) -> None:
    t = tmp_path / "t"
    write(t, 0, [{"metaData": meta()}])
    write(t, 1, [{"commitInfo": {"operation": "WRITE"}}])
    (t / "_delta_log" / f"{0:020d}.json").unlink()           # what Delta's cleanup does
    with pytest.raises(lp.LogProtectionError, match="no metaData"):
        lp.is_protected(t)
    rep = lp.table_report(t)
    assert (rep["complete"], rep["protected"], rep["property"]) == (False, False, None)
    assert "commit 0 is missing" in rep["problem"]


@pytest.mark.parametrize("change,problem", [
    ({}, None),
    ({"op": "WRITE"}, "operation ['WRITE']"),
    ({"extra": [{"add": {"path": "x"}}]}, "not only commitInfo and metaData"),
    ({"conf": {"delta.logRetentionDuration": "interval 3650 days"}}, "other properties"),
    ({"conf": {"delta.appendOnly": "false"}}, "other properties"),
    ({"schemaString": "{}"}, "metaData schemaString changed"),
    ({"id": "other"}, "metaData id changed"),
    ({"partitionColumns": ["d"]}, "metaData partitionColumns changed"),
])
def test_only_the_one_alter_counts_as_a_protect_commit(tmp_path: Path, change: dict[str, Any],
                                                      problem: str | None) -> None:
    t = tmp_path / "t"
    write(t, 0, [{"metaData": meta()}])
    v = alter(t, **change)
    got = lp.protect_commit_problems(lp.metadata_at(t, 0)[1], lp.read_actions(t, v))
    if problem is None:
        assert got == []
    else:
        assert any(problem in g for g in got), got


def test_a_second_alter_is_not_a_protect_commit(tmp_path: Path) -> None:
    t = tmp_path / "t"
    write(t, 0, [{"metaData": meta()}])
    alter(t)
    alter(t)
    got = lp.protect_commit_problems(lp.metadata_at(t, 1)[1], lp.read_actions(t, 2))
    assert any("already 'false'" in g for g in got), got
    assert lp.protect_commits(t) == [1]
    assert lp.problems_after(t, 0) == [f"version 2: {g}" for g in got]


def test_problems_after_names_each_commit_that_is_not_an_alter(tmp_path: Path) -> None:
    t = tmp_path / "t"
    write(t, 0, [{"metaData": meta()}])
    write(t, 1, [{"commitInfo": {"operation": "WRITE"}}, {"add": {"path": "a"}}])
    assert lp.problems_after(t, 1) == []
    alter(t)
    assert lp.problems_after(t, 1) == []
    assert lp.problems_after(t, 0)[0].startswith("version 1: actions are ['add', 'commitInfo']")


def test_alter_statement() -> None:
    assert lp.alter_statement("/data/lake/bronze/game_events") == (
        "ALTER TABLE delta.`/data/lake/bronze/game_events` SET TBLPROPERTIES "
        "('delta.enableExpiredLogCleanup' = 'false')")


# --- the wrapper: make log-protect ------------------------------------------------------------

def test_log_protect_alters_every_table_once_checks_and_releases(tmp_path: Path) -> None:
    paths = protect_lake(tmp_path)
    job = Job(paths)
    rep = mr.run_log_protect(list(mr.TABLES), ops_with(job), paths, "/data/lake", live=True,
                             token="mt-log-protect-t")
    assert rep.exit_code == 0, (rep.refused, rep.problems)
    assert job.calls == [("log-protect", list(mr.TABLES), "/data/lake")]
    assert rep.leases == "released" and not paths.writer_lease.exists()
    for t, r in rep.checks["tables"].items():
        assert (r["new_commits"], r["altered_now"], r["property"]) == (1, True, "false"), t
        assert r["commit_problems"] == [] and len(r["protect_commits"]) == 1
    # bronze's ALTER is now after the version silver consumed: a second run accepts it (M3)
    again = Job(paths)
    rep2 = mr.run_log_protect(list(mr.TABLES), ops_with(again), paths, "/data/lake",
                              live=True, token="mt-log-protect-t2")
    assert rep2.exit_code == 0, (rep2.refused, rep2.problems)
    assert again.calls == [] and rep2.checks["todo"] == []          # no job, 0 commits
    assert rep2.preconditions["bronze"]["log_protect_commits_after_consumed"] == [5]
    assert all(r["new_commits"] == 0 for r in rep2.checks["tables"].values())


def test_a_killed_run_is_finished_by_the_same_command(tmp_path: Path) -> None:
    paths = protect_lake(tmp_path)
    for t in ("bronze", "silver", "late"):            # what the killed run had done
        alter(paths.table(t))
    stale(paths, "mt-log-protect-20261218T120000Z-1")
    job = Job(paths)
    rep = mr.run_log_protect(list(mr.TABLES), ops_with(job), paths, "/data/lake", live=True,
                             token="mt-log-protect-t")
    assert rep.exit_code == 0, (rep.refused, rep.problems)
    assert len(rep.takeovers) == 2 and all(Path(t["kept_as"]).exists() for t in rep.takeovers)
    rest = [t for t in mr.TABLES if t not in ("bronze", "silver", "late")]
    assert job.calls == [("log-protect", rest, "/data/lake")]
    assert {t for t, r in rep.checks["tables"].items() if r["new_commits"] == 0} == {
        "bronze", "silver", "late"}
    assert all(len(r["protect_commits"]) == 1 for r in rep.checks["tables"].values())
    assert rep.leases == "released"


@pytest.mark.parametrize("op,holder,match", [
    ("log-protect", "mt-optimize-20261218T120000Z-1", "another maintenance run holds it"),
    ("log-protect", "rp-1", "a replay, gold or another writer"),
    ("optimize", "mt-log-protect-20261218T120000Z-1", "run make log-protect again"),
])
def test_each_side_takes_over_only_its_own_stale_lease(tmp_path: Path, op: str, holder: str,
                                                      match: str) -> None:
    paths = protect_lake(tmp_path)
    stale(paths, holder)
    job = Job(paths)
    if op == "log-protect":
        rep = mr.run_log_protect(list(mr.TABLES), ops_with(job), paths, "/data/lake",
                                 live=True, token="mt-log-protect-t")
    else:
        protect(paths, ["silver"])               # past optimize's own log check (D4.1)
        rep = mr.run(op, ["silver"], ops_with(job), paths, token="mt-optimize-t")
    assert rep.exit_code == 2 and match in (rep.refused or ""), rep.refused
    assert job.calls == [] and lease.read(paths.writer_lease).holder == holder


def test_data_after_the_consumed_version_still_refuses(tmp_path: Path) -> None:
    paths = protect_lake(tmp_path)
    commit(paths.table("bronze"), 5, [{"event_id": "new"}])       # not consumed yet
    job = Job(paths)
    rep = mr.run_log_protect(list(mr.TABLES), ops_with(job), paths, "/data/lake", live=True,
                             token="mt-log-protect-t")
    assert rep.exit_code == 2 and "not caught up: bronze is at v5" in (rep.refused or "")
    assert "not only log-protect ALTERs" in (rep.refused or "")
    assert job.calls == [] and not paths.writer_lease.exists()
    # and the other ops never accept an ALTER there either (5.6: until silver consumes it)
    paths2 = protect_lake(tmp_path / "b")
    alter(paths2.table("bronze"))
    protect(paths2, ["silver"])                  # past optimize's own log check (D4.1)
    rep2 = mr.run("optimize", ["silver"], ops_with(Job(paths2)), paths2, token="mt-o")
    assert rep2.exit_code == 2 and "not caught up: bronze" in (rep2.refused or "")


def test_a_commit_that_changes_more_than_the_property_fails_and_keeps_the_leases(
        tmp_path: Path) -> None:
    paths = protect_lake(tmp_path)
    job = Job(paths, bad={"control": {"conf": {"delta.appendOnly": "false"}}})
    rep = mr.run_log_protect(list(mr.TABLES), ops_with(job), paths, "/data/lake", live=True,
                             token="mt-log-protect-t")
    assert rep.exit_code == 1
    assert [p for p in rep.problems if p.startswith("control: version 1: other properties")]
    assert lease.read(paths.writer_lease).holder == "mt-log-protect-t"
    assert lease.read(paths.gold_lease).holder == "mt-log-protect-t"


def test_a_failed_job_is_checked_and_keeps_the_leases(tmp_path: Path) -> None:
    paths = protect_lake(tmp_path)
    job = Job(paths, exit_code=137)
    rep = mr.run_log_protect(["bronze"], ops_with(job), paths, "/data/lake", live=True,
                             token="mt-log-protect-t")
    assert rep.exit_code == 1 and rep.problems[0].startswith("the maintenance job exited 137")
    assert rep.checks["tables"]["bronze"]["property"] == "false"
    assert rep.leases.startswith("kept")


def test_an_incomplete_log_refuses_before_any_write(tmp_path: Path) -> None:
    paths = protect_lake(tmp_path)
    (paths.table("silver") / "_delta_log" / f"{0:020d}.json").unlink()    # silver: v0-v3
    (paths.table("replays") / "_delta_log" / f"{0:020d}.json").unlink()   # replays: only v0
    job = Job(paths)
    rep = mr.run_log_protect(list(mr.TABLES), ops_with(job), paths, "/data/lake", live=True,
                             token="mt-log-protect-t")
    assert rep.exit_code == 2, rep
    assert "'silver': 'JSON commit 0 is missing (the oldest left is version 1)'" in (
        rep.refused or "")
    assert "'replays': 'no JSON commit'" in (rep.refused or "")
    assert job.calls == [] and not paths.writer_lease.exists()


def test_a_copy_uses_its_own_folder_and_takes_no_backup(tmp_path: Path) -> None:
    live = mr.Paths(tmp_path / "data")
    copy = protect_lake(tmp_path / "data" / "scratch" / "x").data     # lake + checkpoints
    paths, container, is_live = mr.log_paths(copy / "lake", live)
    assert (paths.data, container, is_live) == (copy, "/data/scratch/x/data/lake", False)
    assert paths.writer_lease == copy / "lake" / "_control" / "writer.lease"
    assert paths.checkpoint == copy / "checkpoints" / "silver"
    for bad, match in ((live.lake, "not the live lake"), (tmp_path / "lake", "not the live"),
                       (copy / "other", "named 'lake'")):
        with pytest.raises(mr.Refused, match=match):
            mr.log_paths(bad, live)
    job = Job(paths)
    rep = mr.run_log_protect(["dlq"], ops_with(job), paths, container, live=False,
                             backup_label="pre-x", token="mt-log-protect-t")
    assert rep.exit_code == 2 and "a copy needs none" in (rep.refused or "")
    rep = mr.run_log_protect(["dlq"], ops_with(job), paths, container, live=False,
                             token="mt-log-protect-t")
    assert rep.exit_code == 0 and job.calls == [("log-protect", ["dlq"], container)]
    assert rep.leases == "released"


def test_a_copy_without_its_checkpoints_refuses(tmp_path: Path) -> None:
    paths = protect_lake(tmp_path)
    import shutil

    shutil.rmtree(paths.checkpoint)
    rep = mr.run_log_protect(["dlq"], ops_with(Job(paths)), paths, "/data/x/lake", live=False,
                             token="mt-log-protect-t")
    assert rep.exit_code == 2 and "plan M1" in (rep.refused or "")


def test_log_check_and_main(tmp_path: Path, capsys: pytest.CaptureFixture[str],
                            monkeypatch: pytest.MonkeyPatch) -> None:
    paths = protect_lake(tmp_path)
    rep, code = mr.log_check(paths, list(mr.TABLES))
    assert (code, rep["complete"], rep["protected"], rep["of"]) == (1, 10, 0, 10)
    for t in mr.TABLES:
        alter(paths.table(t))
    rep, code = mr.log_check(paths, list(mr.TABLES))
    assert (code, rep["protected"]) == (0, 10)
    monkeypatch.chdir(tmp_path)                       # main's live Paths() is data/ here
    assert mr.main(["--op", "log-check"]) == 0
    assert capsys.readouterr().out.startswith("LOGCHECK ")
    assert mr.main(["--op", "log-protect"]) == 2      # no --confirm: nothing runs
    assert "CONFIRM=1" in capsys.readouterr().err
    assert mr.main(["--op", "log-check", "--tables", "nope"]) == 2


def test_log_check_reports_temp_files_and_never_fails_on_them(tmp_path: Path) -> None:
    paths = protect_lake(tmp_path)
    for t in mr.TABLES:
        alter(paths.table(t))
    log = paths.table("dlq") / "_delta_log"
    temp = [".00000000000000000001.crc.86f89829.tmp",        # the rehearsal's kill left
            "..00000000000000000001.crc.86f89829.tmp.crc"]   # these two (report 4.3)
    for name in [*temp, ".00000000000000000001.json.crc"]:   # the last: Hadoop's normal .crc
        (log / name).write_bytes(b"x")
    rep, code = mr.log_check(paths, list(mr.TABLES))
    assert (code, rep["protected"], rep["temp_files"]) == (0, 10, 2)
    assert rep["temp_files_by_table"] == {"dlq": sorted(temp)}
    assert rep["tables"]["dlq"]["temp_files"] == sorted(temp)
    assert rep["tables"]["silver"]["temp_files"] == []
    assert lp.temp_files(tmp_path / "no-table") == []
    (paths.table("bronze") / "_delta_log" / f"{1:020d}.json").unlink()   # a real failure
    rep, code = mr.log_check(paths, list(mr.TABLES))
    assert (code, rep["complete"], rep["temp_files"]) == (1, 9, 2)


# --- the start-up check of the job, gold and replay (D4.1) ------------------------------------

def test_unprotected_lists_each_existing_table_whose_log_does_not_say_false(
        tmp_path: Path) -> None:
    names = ("absent", "empty_log", "unset", "true", "false", "no_json", "no_metadata")
    t = {n: tmp_path / n for n in names}
    (t["empty_log"] / "_delta_log").mkdir(parents=True)      # no Delta file yet: absent
    write(t["unset"], 0, [{"metaData": meta()}])
    write(t["true"], 0, [{"metaData": meta(**{PROP: "true"})}])
    write(t["false"], 0, [{"metaData": meta()}])
    alter(t["false"])
    (t["no_json"] / "_delta_log").mkdir(parents=True)        # only a checkpoint is left
    (t["no_json"] / "_delta_log" / f"{10:020d}.checkpoint.parquet").write_bytes(b"x")
    write(t["no_metadata"], 0, [{"metaData": meta()}])
    write(t["no_metadata"], 1, [{"commitInfo": {"operation": "WRITE"}}])
    (t["no_metadata"] / "_delta_log" / f"{0:020d}.json").unlink()   # what the cleanup does
    assert [n for n in names if lp.has_log(t[n])] == ["unset", "true", "false", "no_json",
                                                      "no_metadata"]
    got = lp.unprotected(t)
    assert sorted(got) == ["no_json", "no_metadata", "true", "unset"]
    assert got["unset"] == f"{PROP} is not set"
    assert got["true"] == f"{PROP} is 'true'"
    assert "no JSON commit" in got["no_json"] and "no metaData" in got["no_metadata"]
    assert lp.unprotected({"false": t["false"], "absent": t["absent"]}) == {}
    msg = lp.refusal("gold", {"match_results": got["unset"], "gold_runs": got["true"]})
    assert msg.startswith("gold refuses to start: Delta's log cleanup is not turned off on "
                          "2 table(s) it writes (gold_runs: ")
    assert f"match_results: {PROP} is not set" in msg
    assert "make log-protect CONFIRM=1" in msg and "D4.1" in msg


def test_gold_checks_the_tables_it_writes_by_log_checks_names() -> None:
    """Silver's and replay's lists import pyspark: tests/spark/test_phase4_log_pins.py."""
    from streaming import gold
    from streaming.config import GoldJobConfig

    live = {name: f"/data/lake/{rel}" for name, rel in mr.TABLES.items()}
    g = gold.log_protected_tables(GoldJobConfig())
    assert sorted(g) == ["champion_patch_stats", "gold_runs", "match_results"]
    assert {n: live[n] for n in g} == g


# --- the job's side (no Spark) ----------------------------------------------------------------

def test_the_job_side_of_log_protect(tmp_path: Path) -> None:
    assert m.parse_tables("log-protect", None) == list(m.TABLES)
    m.check_leases(str(tmp_path), "mt-log-protect-t")                 # a copy, other ops: none
    with pytest.raises(m.Refused, match="not held"):
        m.check_leases(str(tmp_path), "mt-log-protect-t", any_lake=True)
    ok = {"table": "x", "version_before": 3, "version_after": 4, "protected_after": True}
    assert m.table_failed("log-protect", ok) is None
    assert m.table_failed("log-protect", {**ok, "version_after": 3, "skipped": "already"}) is None
    assert "2 new commit" in (m.table_failed("log-protect", {**ok, "version_after": 5}) or "")
    assert "protected=False" in (m.table_failed("log-protect",
                                                {**ok, "protected_after": False}) or "")
    assert m.table_failed("log-protect", {"table": "x", "skipped": "no Delta table"})
