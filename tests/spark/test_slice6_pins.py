"""Phase 3 slice 6a: pins V1-V5, taken before any slice 6 code (plan section 9).

Every table lives in pytest's tmp_path; nothing touches the live lake. "7 days later" is
simulated by deleting, by hand, the data files a later commit removed (what VACUUM with
RETAIN 168 HOURS would delete a week later); "30 days later" by setting old log files'
mtimes back. The retention of a table is never shortened and the safety check is never
turned off.

    V1  count() and a row read at a version whose data files are gone.
    V2  what R12 (b, g, h) and R13 do today when a replay's or a gold run's cut can no
        longer be read.
    V3  OPTIMIZE of silver and control, then the job starts (guard resume), runs one
        more batch, and verify's rules are unchanged (compared with a lake without it).
    V4  VACUUM on control, late, the DLQ and resolutions: its commits, then the job and
        verify as in V3; on a gold table, R13g FAILs (finding 1 of the plan).
    V5  Delta 4.4.1 log cleanup at its default retention (30 days): which commit files
        go, and what our stdlib readers and time travel do then. Nothing went: every aged
        file had one mtime (cause VERIFIED in Phase 4, pin L1b). Its tables are created
        with cleanup on (Phase 4 C2), since the session default turns it off.
    V6  (added after V5) Delta refuses time travel to a commit older than
        delta.deletedFileRetentionDuration (7 days) unless it is the newest version,
        with or without VACUUM.
"""

from __future__ import annotations

import json
import os
import shutil
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from common import delta_log as dl  # noqa: E402
from e2e import faults_check as fc  # noqa: E402
from streaming import gold as gd  # noqa: E402
from streaming import lease  # noqa: E402
from streaming import oracle_gold as ogd  # noqa: E402
from streaming import oracle_replay as orp  # noqa: E402
from streaming import replay as rp  # noqa: E402
from streaming.config import GoldJobConfig, SilverJobConfig  # noqa: E402
from streaming.silver import prepare_silver, start_silver_query  # noqa: E402
from streaming.verify_manifest import evaluate_gold, gold_section, replay_section  # noqa: E402
from tests.spark.dlq_helpers import _cfg  # noqa: E402
from tests.spark.test_dlq_oracle import FIXTURE, MESSAGES, _append, check, fixture_df  # noqa: E402

LISTING_PARALLELISM = "spark.sql.sources.parallelPartitionDiscovery.parallelism"
CLEANUP = "delta.enableExpiredLogCleanup"
THIRD = len(MESSAGES) // 3
PARTS = (MESSAGES[:THIRD], MESSAGES[THIRD:2 * THIRD], MESSAGES[2 * THIRD:])


def _removed_not_live(table: str) -> list[str]:
    """Data files some commit removed and the newest version does not list."""
    commits = dl.read_commits(Path(table))
    live = {unquote(a["path"]) for a in dl.live_adds(commits)}
    removed = {unquote(a["remove"]["path"]) for _, acts in commits for a in acts
               if "remove" in a}
    return sorted(removed - live)


def _as_if_vacuumed_a_week_later(table: str) -> list[str]:
    """Delete what VACUUM RETAIN 168 HOURS would delete 7 days after the removes (the
    removed files and their Hadoop .crc), by hand, on a temporary table only."""
    gone = _removed_not_live(table)
    for rel in gone:
        f = Path(table) / rel
        f.unlink()
        crc = f.with_name(f".{f.name}.crc")
        if crc.exists():
            crc.unlink()
    return gone


def _outcome(fn: Any) -> tuple[str, Any]:
    try:
        return "ok", fn()
    except Exception as exc:  # noqa: BLE001 (the pin records which error it is)
        return type(exc).__name__, str(exc).splitlines()[0][:300] if str(exc) else ""


def _comparable(df: Any) -> Any:
    """Map columns as JSON text: EXCEPT ALL does not take map columns."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import MapType

    return df.select(*[F.to_json(f.name).alias(f.name) if isinstance(f.dataType, MapType)
                       else F.col(f.name) for f in df.schema.fields])


def _stream(spark: SparkSession, cfg: SilverJobConfig) -> str:
    mode = prepare_silver(spark, cfg)
    q = start_silver_query(spark, cfg, trigger={"availableNow": True})
    q.awaitTermination(300)
    assert q.exception() is None, q.exception()
    return mode


# --- V1 --------------------------------------------------------------------------------------

def test_v1_count_and_rows_at_a_version_whose_files_are_gone(spark: SparkSession,
                                                             tmp_path: Path) -> None:
    t = str(tmp_path / "t")
    for i in range(3):
        spark.range(i * 10, i * 10 + 10).coalesce(1).write.format("delta").mode("append").save(t)
    spark.sql(f"OPTIMIZE delta.`{t}`").collect()                     # version 3
    assert len(_as_if_vacuumed_a_week_later(t)) == 3
    newest = spark.read.format("delta").load(t).count()
    at2 = spark.read.format("delta").option("versionAsOf", 2)
    count = _outcome(lambda: at2.load(t).count())
    rows = _outcome(lambda: len(at2.load(t).collect()))
    print("V1", {"newest": newest, "count_v2": count, "rows_v2": rows})
    assert newest == 30
    # PINNED (2026-12-11, Delta 4.4.1): see the assertions below, set from the observation.
    assert count[0] == "ok" and count[1] == 30, count       # answered from the log's stats
    assert rows[0] != "ok", rows                            # a row read needs the files


# --- a lake with a replay and two gold runs (V2, V3, V4) -------------------------------------

@pytest.fixture(scope="module")
def base(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Parts 1 and 2 of the slice 2 fixture run through the real stream (2 batches); gold
    run 1; replay rp-1 of bad_enum; gold run 2 at the replay's cut. Part 3 is appended
    by the tests themselves after their maintenance step."""
    root = tmp_path_factory.mktemp("s6") / "lake"
    s = _cfg(root)
    g = GoldJobConfig(s)
    for part in PARTS[:2]:
        _append(spark, s, fixture_df(spark, part))
        _stream(spark, s)
    assert gd.run_gold(spark, g, None)["run_id"] == 1
    lease.acquire(s.lease_path, "rp-1")
    try:
        rp.run_replay(spark, s, rp.ReplayRequest("rp-1", 2, ("bad_enum",)))
    finally:
        lease.release(s.lease_path, "rp-1")
    assert gd.run_gold(spark, g, None)["cut_source"] == "replay rp-1"
    (root.parent / "run.json").write_text(json.dumps(FIXTURE["manifest"]), encoding="utf-8")
    return root


@pytest.fixture
def lake(base: Path, tmp_path: Path) -> Iterator[GoldJobConfig]:
    shutil.copytree(base, tmp_path / "lake")
    shutil.copy(base.parent / "run.json", tmp_path / "run.json")
    yield GoldJobConfig(_cfg(tmp_path / "lake"))


def _r12(spark: SparkSession, s: SilverJobConfig) -> dict[str, Any]:
    silver = spark.read.format("delta").load(s.table_path)
    late = spark.read.format("delta").load(s.late_path)
    return replay_section(spark, silver, late, s.control_path, s.dlq_path,
                          s.resolutions_path, s.replays_path, s.table_path, s.late_path,
                          {"mode": "all"})


def _r13(spark: SparkSession, g: GoldJobConfig) -> tuple[str, dict[str, Any]]:
    s = g.silver
    out = gold_section(spark, s.table_path, s.late_path, s.control_path, s.replays_path,
                       g.gold_path)
    verdict, _ = evaluate_gold(out)
    return verdict, out


def _part3_then_check(spark: SparkSession, g: GoldJobConfig, tmp_path: Path
                      ) -> tuple[str, set[str], dict[str, Any]]:
    s = g.silver
    _append(spark, s, fixture_df(spark, PARTS[2]))
    mode = _stream(spark, s)
    rules, rep, _ = check(spark, s, tmp_path / "run.json")
    return mode, rules, rep


def test_v2_r12_and_r13_when_old_cuts_are_gone(spark: SparkSession, lake: GoldJobConfig,
                                               tmp_path: Path) -> None:
    s = lake.silver
    assert orp.r12_verdict(_r12(spark, s))[0] == "PASS"
    assert _r13(spark, lake)[0] == "PASS"
    spark.sql(f"OPTIMIZE delta.`{s.table_path}`").collect()
    spark.sql(f"OPTIMIZE delta.`{s.late_path}`").collect()
    spark.sql(f"OPTIMIZE delta.`{s.dlq_path}`").collect()
    gone = {t: _as_if_vacuumed_a_week_later(t)
            for t in (s.table_path, s.late_path, s.dlq_path)}
    assert gone[s.table_path], "OPTIMIZE compacted nothing in silver: the pin proves nothing"
    r12 = _outcome(lambda: _r12(spark, s))
    r13 = _outcome(lambda: _r13(spark, lake))
    print("V2", {"gone": {k: len(v) for k, v in gone.items()}, "r12": r12[0],
                 "r12_detail": r12[1] if r12[0] != "ok" else orp.r12_verdict(r12[1]),
                 "r13": r13[0] if r13[0] != "ok" else r13[1][0],
                 "r13_read_error": r13[1][1].get("read_error") if r13[0] == "ok" else r13[1]})
    # PINNED (2026-12-11): R12 raised (finding 2); R13 catches the read (read_error) and
    # says "not checkable". Since slice 6a step 6 (D3.11) R12 catches it too: rp-1's cut
    # is listed as unreadable, R12 is "not checkable", and no part fails.
    assert r12[0] == "ok", r12
    assert [u["replay_id"] for u in r12[1]["unreadable_cuts"]] == ["rp-1"], r12[1]
    assert orp.r12_verdict(r12[1])[0].startswith("not checkable"), orp.r12_verdict(r12[1])
    assert r13[0] == "ok" and r13[1][0].startswith("not checkable"), r13
    assert r13[1][1].get("read_error"), r13[1][1]


# --- V3 --------------------------------------------------------------------------------------

def test_v3_optimize_silver_and_control_changes_nothing_the_job_or_verify_see(
        spark: SparkSession, base: Path, tmp_path: Path) -> None:
    out: dict[str, Any] = {}
    for name in ("plain", "optimized"):
        root = tmp_path / name
        shutil.copytree(base, root / "lake")
        shutil.copy(base.parent / "run.json", root / "run.json")
        g = GoldJobConfig(_cfg(root / "lake"))
        s = g.silver
        if name == "optimized":
            for t in (s.table_path, s.control_path):
                v0 = dl.current_version(t)
                before = _comparable(spark.read.format("delta").load(t))
                m = spark.sql(f"OPTIMIZE delta.`{t}`").first()["metrics"]
                after = _comparable(spark.read.format("delta").load(t))
                assert (before.exceptAll(after).count(), after.exceptAll(before).count()) == (0, 0)
                assert dl.appended_between(t, v0, dl.current_version(t)).rows == 0
                out[f"OPTIMIZE {Path(t).name}"] = {"removed": m["numFilesRemoved"],
                                                    "added": m["numFilesAdded"]}
        mode, rules, rep = _part3_then_check(spark, g, root)
        tables = {}
        for t in ("table_path", "late_path", "dlq_path"):
            tables[t] = sorted(map(str, (r["event_id"] for r in spark.read.format("delta")
                                         .load(getattr(s, t)).select("event_id").collect())))
        out[name] = {"mode": mode, "failing": rules, "verdicts": rep["dlq"].get("verdicts"),
                     "tables": tables}
    print("V3", {k: (v if k.startswith("OPTIMIZE ") else
                     {"mode": v["mode"], "failing": v["failing"]}) for k, v in out.items()})
    assert all(v["removed"] >= 2 for k, v in out.items() if k.startswith("OPTIMIZE ")), out
    assert len([k for k in out if k.startswith("OPTIMIZE ")]) == 2
    assert out["optimized"]["mode"] == "resume"
    assert out["optimized"]["failing"] == out["plain"]["failing"] == set()
    assert out["optimized"]["tables"] == out["plain"]["tables"]


# --- V4 --------------------------------------------------------------------------------------

def test_v4_vacuum_commits_are_accepted_by_the_job_and_verify_but_trip_r13g(
        spark: SparkSession, lake: GoldJobConfig, tmp_path: Path) -> None:
    s = lake.silver
    old = spark.conf.get(LISTING_PARALLELISM)
    spark.conf.set(LISTING_PARALLELISM, "2")
    commits = {}
    try:
        for t in (s.control_path, s.late_path, s.dlq_path, s.resolutions_path,
                  lake.match_results_path):
            v0 = dl.current_version(t)
            spark.sql(f"VACUUM delta.`{t}` RETAIN 168 HOURS").collect()
            ops = [next(a["commitInfo"]["operation"] for a in dl.read_commit(t, v)
                        if "commitInfo" in a) for v in range(v0 + 1, dl.current_version(t) + 1)]
            commits[Path(t).name] = ops
    finally:
        spark.conf.set(LISTING_PARALLELISM, old)
    r13, g = _r13(spark, lake)
    mode, rules, _ = _part3_then_check(spark, lake, tmp_path)
    print("V4", {"commits": commits, "r13": r13,
                 "r13_failing": sorted(ogd.failing_parts(g["r13"])), "mode": mode,
                 "failing": rules})
    # PINNED (2026-12-11): each VACUUM, even one that deletes nothing, writes VACUUM START
    # and VACUUM END; the job resumes and verify's silver/DLQ rules do not change; R13g
    # FAILs on the two commits of the gold table (so gold stays out of VACUUM, Q3 A).
    assert all(ops == ["VACUUM START", "VACUUM END"] for ops in commits.values()), commits
    assert mode == "resume" and rules == set(), rules
    assert r13 == "FAIL" and ogd.failing_parts(g["r13"]) == {"g"}, g["r13"]


# --- V5 --------------------------------------------------------------------------------------

def _age_log(t: str, upto: int, days: float) -> None:
    then = time.time() - days * 86400
    for f in (Path(t) / "_delta_log").iterdir():
        if f.name[:20].isdigit() and int(f.name[:20]) <= upto:
            os.utime(f, (then, then))


def _readers(spark: SparkSession, t: str) -> dict[str, Any]:
    """What time travel and our stdlib readers do on table t (V5)."""
    return {
        "time_travel_v5": _outcome(lambda: spark.read.format("delta")
                                   .option("versionAsOf", 5).load(t).count()),
        "count_newest": spark.read.format("delta").load(t).count(),
        "read_commit_5": _outcome(lambda: len(dl.read_commit(t, 5))),
        "appended_between_3_8": _outcome(lambda: dl.appended_between(t, 3, 8).rows),
        "reconcile_records": _outcome(lambda: dl.reconcile(dl.read_commits(Path(t)))["records"]),
        "live_files_in_range": _outcome(lambda: dl.live_files_in_range(
            dl.read_commits(Path(t)), "x", "a", "b")),
        "latest_txn": _outcome(lambda: dl.latest_txn_in_commits(t, "q-1")),
        "latest_txn_other_app": _outcome(lambda: dl.latest_txn_in_commits(t, "q-0")),
        "table_id": _outcome(lambda: dl.table_id(t)),
        "faults_check_table_state": _outcome(lambda: fc.table_state(Path(t)).rows),
    }


def _cleanup_case(spark: SparkSession, t: str, age_upto: int, age_days: float,
                  retention: str | None) -> dict[str, Any]:
    """Versions 0-24 (checkpoints at 10, 20), log files 0..age_upto aged, then versions
    25-30: the checkpoint at 30 is when Delta may clean the log. Version 0 creates the
    table with cleanup on (Phase 4 C2: the session default now turns it off), read back
    from its JSON log."""
    def put(i: int) -> None:
        w = (spark.range(i, i + 1).coalesce(1).write.format("delta").mode("append")
             .option("txnAppId", "q-1").option("txnVersion", i))
        if i == 0:                       # a writer option sets a property at creation (P2)
            w = w.option(CLEANUP, "true")
        w.save(t)
    put(0)
    meta0 = next(a["metaData"] for a in dl.read_commit(t, 0) if "metaData" in a)
    assert (meta0.get("configuration") or {}).get(CLEANUP) == "true", meta0
    for i in range(1, 25):
        put(i)
    if retention:
        spark.sql(f"ALTER TABLE delta.`{t}` SET TBLPROPERTIES "
                  f"('delta.logRetentionDuration' = '{retention}')")     # version 25
    _age_log(t, age_upto, age_days)
    aged = sorted(f.name for f in (Path(t) / "_delta_log").iterdir()
                  if time.time() - f.stat().st_mtime > (age_days - 0.5) * 86400)
    for i in range(25 + (1 if retention else 0), 31):
        put(i)
    time.sleep(20)                       # in case Delta cleans the log after the commit
    left = sorted(int(f.name[:20]) for f in (Path(t) / "_delta_log").iterdir()
                  if dl.COMMIT_RE.match(f.name))
    cps = sorted(f.name[:20].lstrip("0") or "0" for f in (Path(t) / "_delta_log").iterdir()
                 if ".checkpoint" in f.name)
    return {"aged_checkpoints": [a for a in aged if ".checkpoint" in a],
            "aged_files": len(aged), "commits_left": [left[0], left[-1], len(left)],
            "checkpoints_left": cps, **_readers(spark, t)}


def test_v5_log_cleanup_and_what_our_readers_do(spark: SparkSession, tmp_path: Path) -> None:
    # V5 starts Delta itself, so it passes alone (-k v5) too. Run alone, nothing had used
    # Delta in the JVM yet, and reading TT_KEY raised SQL_CONF_NOT_FOUND; after V1 it
    # passed (Phase 4 slice 1 report 2, open item 1). The read before the write is
    # printed, not asserted: it depends on the tests that ran before.
    before_delta = _outcome(lambda: spark.conf.get(TT_KEY))
    spark.range(1).write.format("delta").save(str(tmp_path / "start_delta"))
    print("V5 TT_KEY read before V5's first Delta write", before_delta)
    # Delta's default for the 7-day check (V6): V2 runs verify in this same session, and
    # verify turns the check off (allow_recorded_cut_reads, D1 A).
    spark.conf.unset(TT_KEY)
    assert spark.conf.get(TT_KEY) == "true"
    obs = {
        # (a) the owner's case: commits AND checkpoints 0-20 are 40 days old, so the
        #     cleanup boundary (the newest commit older than 30 days) is checkpoint 20
        "a_boundary_on_checkpoint_default": _cleanup_case(spark, str(tmp_path / "a"), 20, 40,
                                                          None),
        # (b) the first run's case: 0-24 are 40 days old; the boundary 24 has no checkpoint
        "b_boundary_off_checkpoint_default": _cleanup_case(spark, str(tmp_path / "b"), 24, 40,
                                                           None),
        # (c) the shortest retention Delta accepts (it must be >= the 7-day file
        #     retention, see below): 0-20 ten days old, logRetentionDuration 7 days
        "c_boundary_on_checkpoint_7days": _cleanup_case(spark, str(tmp_path / "c"), 20, 10,
                                                        "interval 7 days"),
    }
    one_day = str(tmp_path / "d")
    spark.range(1).write.format("delta").save(one_day)
    try:
        spark.sql(f"ALTER TABLE delta.`{one_day}` SET TBLPROPERTIES "
                  "('delta.logRetentionDuration' = 'interval 1 days')").collect()
        obs["d_one_day_retention"] = ("ok", "")
    except Exception as exc:  # noqa: BLE001 (the pin records the refusal)
        msg = str(exc)
        i = msg.find("requirement failed")
        obs["d_one_day_retention"] = (type(exc).__name__, msg[i:i + 200])
    for k, v in obs.items():
        print("V5", k, v)
    a, b, c, d = obs.values()
    assert d[0] != "ok" and "needs to be greater than or equal to" in d[1], d
    # PINNED (2026-12-11): set from the observation; see D3.11 and the 6a report.
    assert (a["count_newest"], b["count_newest"], c["count_newest"]) == (31, 31, 30)
    assert a["aged_checkpoints"] and c["aged_checkpoints"]
    assert b["commits_left"] == [0, 30, 31]          # no cleanup: boundary not a checkpoint
    # No case deleted a commit file, not even (a) and (c), whose cleanup boundary is the
    # aged checkpoint 20. Cause VERIFIED by pin L1b (Phase 4 slice 1,
    # test_phase4_log_pins.py): _age_log gives every aged file ONE mtime; with equal mtimes
    # Delta 4.4.1 deletes nothing, with increasing mtimes (L1) it deletes JSON 0-19. Delta
    # treats a file whose time is not after the previous version's as 1 ms newer than it
    # and keeps it with the group (Phase 4 plan 5.2, rule 5). Every stdlib reader works;
    # time travel to version 5 is refused by the 7-day rule (V6), not by a missing log.
    for o in (a, b, c):
        assert o["commits_left"][0] == 0, o["commits_left"]
        assert {k: o[k][0] for k in ("read_commit_5", "appended_between_3_8",
                                     "faults_check_table_state", "live_files_in_range",
                                     "table_id")} == dict.fromkeys(
            ("read_commit_5", "appended_between_3_8", "faults_check_table_state",
             "live_files_in_range", "table_id"), "ok")
        assert o["time_travel_v5"][0] == "AnalysisException"


# --- V6 (added after V5's observation) -------------------------------------------------------

TT_KEY = "spark.databricks.delta.vacuum.enforceTimeTravelWithinDeletedFileRetentionDuration"


def test_v6_time_travel_to_a_commit_older_than_7_days_is_refused_without_any_vacuum(
        spark: SparkSession, tmp_path: Path) -> None:
    t = str(tmp_path / "t")
    for i in range(5):                                   # versions 0-4
        spark.range(i, i + 1).coalesce(1).write.format("delta").mode("append").save(t)
    spark.conf.unset(TT_KEY)                             # Delta's default, whatever ran before
    rd = spark.read.format("delta")
    obs: dict[str, Any] = {"conf": _outcome(lambda: spark.conf.get(TT_KEY))}
    _age_log(t, 1, 8)                                    # versions 0-1: 8 days old
    _age_log_one(t, 2, 6)                                # version 2: 6 days old
    obs["v1_8d"] = _outcome(lambda: rd.option("versionAsOf", 1).load(t).count())
    obs["v2_6d"] = _outcome(lambda: rd.option("versionAsOf", 2).load(t).count())
    obs["v4_new"] = _outcome(lambda: rd.option("versionAsOf", 4).load(t).count())
    _age_log(t, 4, 8)                                    # now the newest version is old too
    obs["newest_load_8d"] = _outcome(lambda: rd.load(t).count())
    obs["newest_versionAsOf_8d"] = _outcome(lambda: rd.option("versionAsOf", 4).load(t).count())
    obs["newest_sql_8d"] = _outcome(
        lambda: spark.sql(f"SELECT count(*) FROM delta.`{t}` VERSION AS OF 4").first()[0])
    spark.conf.set(TT_KEY, "false")
    try:
        obs["v1_8d_conf_off"] = _outcome(lambda: rd.option("versionAsOf", 1).load(t).count())
    finally:
        spark.conf.unset(TT_KEY)
    print("V6", obs)
    # PINNED (2026-12-11): set from the observation; see the 6a STOP report.
    assert obs["v1_8d"][0] == "AnalysisException"
    assert "BEYOND_DELETED_FILE_RETENTION" in obs["v1_8d"][1]
    assert obs["v2_6d"] == ("ok", 3) and obs["v4_new"] == ("ok", 5)
    assert obs["newest_load_8d"] == ("ok", 5)
    assert obs["v1_8d_conf_off"] == ("ok", 2)


def _age_log_one(t: str, version: int, days: float) -> None:
    then = time.time() - days * 86400
    for f in (Path(t) / "_delta_log").iterdir():
        if f.name[:20].isdigit() and int(f.name[:20]) == version:
            os.utime(f, (then, then))


# --- V7 (owner, 2026-12-11): the live job after an idle week ---------------------------------

def _age_lake_logs(root: Path, days: float) -> int:
    then, n = time.time() - days * 86400, 0
    for log in root.rglob("_delta_log"):
        for f in log.iterdir():
            if f.is_file():
                os.utime(f, (then, then))
                n += 1
    return n


def test_v7_the_silver_stream_resumes_from_a_bronze_start_version_older_than_7_days(
        spark: SparkSession, tmp_path: Path) -> None:
    """Part 1 streamed; part 2 written to bronze while the job is down; then the whole lake
    sits 8 days (every Delta log file aged, so the stream's next bronze version is 8 days
    old and not the newest); part 3 arrives fresh; the job starts. Delta's default
    setting (V6) is on, as in the job."""
    spark.conf.unset(TT_KEY)
    assert spark.conf.get(TT_KEY) == "true"
    s = _cfg(tmp_path / "lake")
    shutil.copy(Path("tests/fixtures/bad_run.json"), tmp_path / "unused.json")
    (tmp_path / "run.json").write_text(json.dumps(FIXTURE["manifest"]), encoding="utf-8")
    _append(spark, s, fixture_df(spark, PARTS[0]))
    _stream(spark, s)
    start_v = dl.current_version(s.bronze_path) + 1
    _append(spark, s, fixture_df(spark, PARTS[1]))                 # bronze start_v, not read
    aged = _age_lake_logs(tmp_path / "lake", 8)
    _append(spark, s, fixture_df(spark, PARTS[2]))                 # fresh, the newest
    outcome = _outcome(lambda: _stream(spark, s))
    rules, rep, _ = check(spark, s, tmp_path / "run.json") if outcome[0] == "ok" else (
        None, None, None)
    print("V7", {"start_version": start_v, "aged_log_files": aged, "stream": outcome,
                 "failing": rules,
                 "verdicts": rep["dlq"].get("verdicts") if rep else None})
    # PINNED (2026-12-11): if the stream is refused here, slice 6a STOPs (owner's rule).
    assert outcome == ("ok", "resume"), outcome
    assert rules == set(), rules
