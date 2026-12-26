"""Phase 4 slice 1: pins on Delta 4.4.1's log cleanup, and tests of our protection.

Plan `docs/plans/phase4-plan.md` section 5.7 (changes C1, C2, M6 of section 0). Every table
lives in pytest's tmp_path; nothing touches the live lake. "40 days later" is simulated by
setting old log files' mtimes back, as V5 does (`test_slice6_pins.py`).

Cleanup on at the start (C2): the session default of slice 1 will create every new table
with cleanup off, the test session's included. So each pin that needs cleanup on creates
its table with `delta.enableExpiredLogCleanup = true` (as the job creates tables:
`DeltaTable.createIfNotExists`, appendOnly) and asserts that value from the JSON log of
version 0, not from Spark. The appends are then versions 1, 2, ...

    L1   cleanup fires: versions 0-24 aged 40 days with increasing mtimes; checkpoint 30
         deletes JSON 0-19 and checkpoint 10, keeps checkpoint 20 and JSON 20-30.
    L1b  the same with every aged file at one mtime: nothing deleted (V5's cause).
    L1c  the cutoff is the start of the UTC day 30 days back: files 60 s before it go,
         files 60 s after it stay although they are older than 30 days.
    L2   the property set to false (an ALTER) before the aging: nothing deleted.
    L2b  the ALTER's own commit lands on checkpoint version 30 while groups are already
         expired: REPORTED (it decides the plan's late-ALTER rule).
    L5a  a stream with the job's source options through an ALTER of its source.
    L5b  the job's own silver query through the ALTER of every table of its lake, judged by
         verify's rules (mine, M6). Every table is created without the property, as the
         live ones were (the session default kept out of those creates).

Taken after the live change (S1.1), with the session default in DELTA_CONF:
    L4   the default reaches every create path of ours (createIfNotExists of bronze, the
         silver job's 6 tables and gold `_runs`; gold's DataFrame overwrite for its result
         tables), read from version 0's JSON metaData; a property set at creation wins; an
         existing table does not get it; gold's overwrite of an existing protected table
         keeps it (owner, 2026-12-18).
    L6   our readers on a log Delta itself cleaned (L1's layout), not on a hand-made gap.
    The start-up checks of the job, gold and replay (D4.1): each refuses a table it writes
    while that table exists without the property, before any write, and passes after the
    ALTER.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from common import delta_log as dl  # noqa: E402
from common.spark_rest import MergeScan  # noqa: E402
from e2e import faults_check as fc  # noqa: E402
from e2e import maintenance_run as mr  # noqa: E402
from e2e import silver_checks  # noqa: E402
from streaming import gold as gd  # noqa: E402
from streaming import lease  # noqa: E402
from streaming import log_protection as lp  # noqa: E402
from streaming import replay as rp  # noqa: E402
from streaming.bronze import bronze_schema, ensure_bronze_table, prepare_bronze  # noqa: E402
from streaming.config import BronzeJobConfig, GoldJobConfig, SilverJobConfig  # noqa: E402
from streaming.silver import SilverStartupError, ensure_silver_tables, prepare_silver  # noqa: E402
from streaming.silver import log_protected_tables as silver_tables  # noqa: E402
from streaming.spark_session import DELTA_CONF, LOG_CLEANUP_DEFAULT_CONF  # noqa: E402
from streaming.start_guard import (  # noqa: E402
    BronzeStartupError,
    committed_source_offset,
    read_checkpoint_state,
)
from tests.spark.dlq_helpers import KAFKA_SCHEMA, _cfg  # noqa: E402
from tests.spark.test_dlq_oracle import FIXTURE, MESSAGES, _append, check, fixture_df  # noqa: E402
from tests.spark.test_slice6_pins import PARTS, _stream  # noqa: E402

PROP = "delta.enableExpiredLogCleanup"
DEFAULT_KEY = "spark.databricks.delta.properties.defaults.enableExpiredLogCleanup"
TT_KEY = "spark.databricks.delta.vacuum.enforceTimeTravelWithinDeletedFileRetentionDuration"
JSON_RE = re.compile(r"^(\d{20})\.json$")
CKPT_RE = re.compile(r"^(\d{20})\.checkpoint.*\.parquet$")
CRC_RE = re.compile(r"^(\d{20})\.crc$")
VERSIONED_RE = re.compile(r"^(\d{20})\.")       # every file Delta's cleanup lists
DAY = 86400


# --- helpers ---------------------------------------------------------------------------------

def _outcome(fn: Callable[[], Any]) -> tuple[str, Any]:
    try:
        return "ok", fn()
    except Exception as exc:  # noqa: BLE001 (the pin records which error it is)
        return type(exc).__name__, str(exc).splitlines()[0][:300] if str(exc) else ""


def _log(t: str) -> Path:
    return Path(t) / "_delta_log"


def _listing(t: str) -> dict[str, list[int]]:
    """Versions of the JSON commits, checkpoints and Delta checksum files left in the log."""
    names = [f.name for f in _log(t).iterdir()]

    def versions(rx: re.Pattern[str]) -> list[int]:
        return sorted(int(m.group(1)) for n in names if (m := rx.match(n)))

    return {"json": versions(JSON_RE), "checkpoint": versions(CKPT_RE), "crc": versions(CRC_RE)}


def _actions(t: str, version: int) -> list[dict[str, Any]]:
    text = (_log(t) / f"{version:020d}.json").read_text(encoding="utf-8")
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def _metadata(t: str, version: int) -> dict[str, Any] | None:
    """The metaData action of one commit, read from its JSON file (None if it has none)."""
    return next((a["metaData"] for a in _actions(t, version) if "metaData" in a), None)


def _config_at(t: str, version: int) -> dict[str, str]:
    meta = _metadata(t, version)
    assert meta is not None, f"{t}: version {version} has no metaData"
    return dict(meta.get("configuration") or {})


def _create(spark: SparkSession, t: str, cleanup: str) -> None:
    """Version 0: an append-only table (id BIGINT) created as the job creates its tables,
    with the cleanup property set at creation (C2); asserted from the JSON log."""
    from delta.tables import DeltaTable

    (DeltaTable.createIfNotExists(spark).location(t).addColumn("id", "BIGINT")
     .property("delta.appendOnly", "true").property(PROP, cleanup).execute())
    conf = _config_at(t, 0)
    assert conf.get(PROP) == cleanup and conf.get("delta.appendOnly") == "true", conf


def _put(spark: SparkSession, t: str, i: int) -> None:
    spark.range(i, i + 1).coalesce(1).write.format("delta").mode("append").save(t)


def _alter_off(spark: SparkSession, t: str) -> None:
    spark.sql(f"ALTER TABLE delta.`{t}` SET TBLPROPERTIES ('{PROP}' = 'false')").collect()


def _age(t: str, upto: int, when: Callable[[int], float]) -> int:
    """mtime = when(v) for every file Delta's cleanup lists (NNN.json, NNN.crc,
    NNN.checkpoint.parquet) of version v <= upto. Returns how many files were aged."""
    n = 0
    for f in _log(t).iterdir():
        m = VERSIONED_RE.match(f.name)
        if m and int(m.group(1)) <= upto:
            ts = when(int(m.group(1)))
            os.utime(f, (ts, ts))
            n += 1
    return n


def _wait_checkpoint(t: str, version: int, timeout_s: float = 30) -> bool:
    """True once `_last_checkpoint` names `version` (it is written before the cleanup runs)."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        with contextlib.suppress(OSError, ValueError, KeyError):
            if json.loads((_log(t) / "_last_checkpoint").read_text())["version"] == version:
                return True
        time.sleep(0.5)
    return False


@contextlib.contextmanager
def _session_conf(spark: SparkSession, key: str, value: str | None) -> Iterator[None]:
    """Set (or, with None, unset) a session setting, then put back what was there."""
    saved = spark.conf.get(key, None)
    if value is None:
        spark.conf.unset(key)
    else:
        spark.conf.set(key, value)
    try:
        yield
    finally:
        if saved is None:
            spark.conf.unset(key)
        else:
            spark.conf.set(key, saved)


def _aged_table(spark: SparkSession, t: str, when: Callable[[int], float],
                alter_at: int | None = None, last: int = 30) -> dict[str, Any]:
    """L1's layout: version 0 creates (cleanup on), 1..24 append (or ALTER at `alter_at`);
    files of versions <= 24 get mtime when(v); then 25..`last` append fresh. Checkpoint 30
    is when Delta may clean the log. Returns the listing right after the last commit
    returned and again 3 s later."""
    _create(spark, t, "true")
    for i in range(1, 25):
        if i == alter_at:
            _alter_off(spark, t)
        else:
            _put(spark, t, i)
    aged = _age(t, 24, when)
    for i in range(25, last + 1):
        _put(spark, t, i)
    at_return = _listing(t)
    wrote = _wait_checkpoint(t, 30)
    time.sleep(3)
    return {"aged_files": aged, "checkpoint_30_written": wrote, "at_return": at_return,
            "after": _listing(t)}


# --- L1, L1b, L1c ----------------------------------------------------------------------------

def test_l1_cleanup_fires_on_checkpoint_30(spark: SparkSession, tmp_path: Path) -> None:
    t = str(tmp_path / "l1")
    base = time.time() - 40 * DAY
    obs = _aged_table(spark, t, lambda v: base + v)        # increasing, like real commits
    count = spark.read.format("delta").load(t).count()
    with _session_conf(spark, TT_KEY, "false"):            # the 7-day rule (V6) off, so a
        tt5 = _outcome(lambda: spark.read.format("delta")  # refusal can only be the log's
                       .option("versionAsOf", 5).load(t).count())
        tt25 = _outcome(lambda: spark.read.format("delta")
                        .option("versionAsOf", 25).load(t).count())
    rc = _outcome(lambda: len(dl.read_commits(Path(t))))
    print("L1", {**obs, "count_newest": count, "time_travel_v5": tt5, "time_travel_v25": tt25,
                 "read_commits": rc,
                 "deleted_before_the_commit_returned": obs["at_return"] == obs["after"]})
    after = obs["after"]
    assert obs["checkpoint_30_written"]
    assert after["json"] == list(range(20, 31)), after        # JSON 0-19 deleted
    assert after["checkpoint"] == [20, 30], after             # checkpoint 10 deleted
    assert count == 30                                        # appends 1..30
    assert tt5[0] != "ok", tt5
    assert tt25 == ("ok", 25), tt25
    assert rc[0] == "DeltaLogError", rc


def test_l1b_equal_mtimes_delete_nothing(spark: SparkSession, tmp_path: Path) -> None:
    t = str(tmp_path / "l1b")
    base = time.time() - 40 * DAY
    obs = _aged_table(spark, t, lambda v: base)               # every aged file the same
    print("L1b", obs)
    assert obs["checkpoint_30_written"]
    assert obs["after"]["json"] == list(range(0, 31)), obs["after"]
    assert obs["after"]["checkpoint"] == [10, 20, 30], obs["after"]


def test_l1c_cutoff_is_the_start_of_the_utc_day(spark: SparkSession, tmp_path: Path) -> None:
    now = datetime.now(UTC)
    into_day = now.hour * 3600 + now.minute * 60 + now.second
    if into_day < 300 or into_day > DAY - 300:
        pytest.skip("within 5 min of UTC midnight: the cutoff's day could change mid-test")
    cutoff = (now.replace(hour=0, minute=0, second=0, microsecond=0)
              - timedelta(days=30)).timestamp()
    out: dict[str, Any] = {}
    for name, offset in (("before_cutoff", -60), ("after_cutoff", 60)):
        t = str(tmp_path / name)
        _create(spark, t, "true")
        for i in range(1, 15):                                # checkpoint 10, written fresh
            _put(spark, t, i)
        aged = _age(t, 9, lambda v, o=offset: cutoff + o + v)  # versions 0-9 only
        for i in range(15, 21):                               # checkpoint 20: cleanup
            _put(spark, t, i)
        wrote = _wait_checkpoint(t, 20)
        time.sleep(3)
        out[name] = {"aged_files": aged, "checkpoint_20_written": wrote, "after": _listing(t)}
    same_day = datetime.now(UTC).date() == now.date()
    print("L1c", {"cutoff": datetime.fromtimestamp(cutoff, UTC).isoformat(),
                  "seconds_into_day": into_day, "same_day": same_day, **out})
    assert same_day
    b, a = out["before_cutoff"], out["after_cutoff"]
    assert b["checkpoint_20_written"] and a["checkpoint_20_written"]
    assert b["after"]["json"] == list(range(10, 21)), b       # 0-9 deleted
    assert b["after"]["checkpoint"] == [10, 20], b
    assert a["after"]["json"] == list(range(0, 21)), a        # kept: newer than the cutoff
    assert a["after"]["checkpoint"] == [10, 20], a


# --- L2, L2b ---------------------------------------------------------------------------------

def test_l2_cleanup_off_deletes_nothing(spark: SparkSession, tmp_path: Path) -> None:
    t = str(tmp_path / "l2")
    base = time.time() - 40 * DAY
    obs = _aged_table(spark, t, lambda v: base + v, alter_at=24)   # version 24 = the ALTER
    conf24 = _config_at(t, 24)
    ops24 = [a["commitInfo"]["operation"] for a in _actions(t, 24) if "commitInfo" in a]
    count = spark.read.format("delta").load(t).count()
    print("L2", {**obs, "config_v24": conf24, "operation_v24": ops24, "count_newest": count})
    assert conf24 == {"delta.appendOnly": "true", PROP: "false"}, conf24
    assert ops24 == ["SET TBLPROPERTIES"], ops24
    assert obs["checkpoint_30_written"]
    assert obs["after"]["json"] == list(range(0, 31)), obs["after"]
    assert obs["after"]["checkpoint"] == [10, 20, 30], obs["after"]
    assert count == 29                                        # appends 1..23 and 25..30


def test_l2b_alter_on_a_checkpoint_version(spark: SparkSession, tmp_path: Path) -> None:
    """REPORTED (plan 5.7): asserted only that the ALTER is version 30 and wrote
    checkpoint 30; whether that checkpoint's cleanup deleted anything is printed."""
    t = str(tmp_path / "l2b")
    _create(spark, t, "true")
    for i in range(1, 30):                                    # 1..29: checkpoints 10, 20
        _put(spark, t, i)
    base = time.time() - 40 * DAY
    aged = _age(t, 24, lambda v: base + v)                    # groups 0-9, 10-19 expired
    before = _listing(t)
    _alter_off(spark, t)                                      # version 30
    at_return = _listing(t)
    wrote = _wait_checkpoint(t, 30)
    time.sleep(3)
    after = _listing(t)
    deleted = sorted(set(before["json"]) - set(after["json"]))
    ops30 = [a["commitInfo"]["operation"] for a in _actions(t, 30) if "commitInfo" in a]
    verdict = "passed: nothing deleted" if not deleted else f"failed: JSON {deleted} deleted"
    print("L2b", {"aged_files": aged, "before": before, "at_return": at_return, "after": after,
                  "checkpoint_30_written": wrote, "operation_v30": ops30,
                  "config_v30": _config_at(t, 30), "deleted_json": deleted,
                  "deleted_checkpoints": sorted(set(before["checkpoint"])
                                                - set(after["checkpoint"])),
                  "L2b": verdict})
    assert ops30 == ["SET TBLPROPERTIES"], ops30
    assert _config_at(t, 30).get(PROP) == "false"
    assert wrote, "the ALTER at version 30 wrote no checkpoint: L2b tests nothing"


# --- L5a, L5b --------------------------------------------------------------------------------

def _newest_offset(checkpoint: str) -> dict[str, Any] | None:
    """The newest committed batch and its bronze end offset (reservoirVersion, index)."""
    got = committed_source_offset(checkpoint)
    if got is None:
        return None
    c, off = got
    return {"batch": c, "reservoirVersion": (off or {}).get("reservoirVersion"),
            "index": (off or {}).get("index")}


def _meta_without_prop(t: str, version: int) -> dict[str, Any]:
    meta = dict(_metadata(t, version) or {})
    conf = dict(meta.get("configuration") or {})
    conf.pop(PROP, None)
    meta["configuration"] = conf
    return meta


def _newest_meta_version(t: str) -> int:
    return max(v for v in _listing(t)["json"] if _metadata(t, v) is not None)


def test_l5a_counter_stream_through_an_alter_of_its_source(spark: SparkSession,
                                                           tmp_path: Path) -> None:
    s = _cfg(tmp_path / "lake")
    src, cp = s.bronze_path, str(tmp_path / "cp_counter")
    with _session_conf(spark, DEFAULT_KEY, None):             # as the live bronze was made
        ensure_bronze_table(spark, src, bronze_schema(spark.createDataFrame([], KAFKA_SCHEMA)))
    assert PROP not in _config_at(src, 0)
    seen: list[tuple[int, list[tuple[int, int]]]] = []

    def record(df: Any, batch_id: int) -> None:
        seen.append((batch_id, sorted((r["kafka_partition"], r["kafka_offset"])
                                      for r in df.select("kafka_partition", "kafka_offset")
                                      .collect())))

    def run() -> int:
        n0 = len(seen)
        q = (spark.readStream.format("delta")
             .option("maxFilesPerTrigger", s.max_files_per_trigger)   # the job's
             .option("maxBytesPerTrigger", s.max_bytes_per_trigger)   # the job's
             .load(src).writeStream.option("checkpointLocation", cp)
             .foreachBatch(record).trigger(availableNow=True).start())
        q.awaitTermination(300)
        assert q.exception() is None, q.exception()
        return len(seen) - n0

    _append(spark, s, fixture_df(spark, PARTS[0]))
    first = run()
    off_before = _newest_offset(cp)
    meta_v = _newest_meta_version(src)
    _alter_off(spark, src)
    v_alter = dl.current_version(src)
    restart = _outcome(run)                                   # no new data
    batches_after_alter = seen[len(seen) - restart[1]:] if restart[0] == "ok" else []
    off_restart = _newest_offset(cp)
    _append(spark, s, fixture_df(spark, PARTS[1]))
    part1 = _outcome(run)
    off_part1 = _newest_offset(cp)
    _append(spark, s, fixture_df(spark, PARTS[2]))
    part2 = _outcome(run)
    got = [o for _, rows in seen for o in rows]
    want = sorted((0, m["offset"]) for m in MESSAGES)
    print("L5a", {"batches_part0": first, "offset_before_alter": off_before,
                  "alter_version": v_alter, "restart_no_data": restart,
                  "batches_after_alter": [(b, len(r)) for b, r in batches_after_alter],
                  "offset_after_restart": off_restart, "part1": part1,
                  "offset_after_part1": off_part1, "part2": part2,
                  "rows_seen": len(got), "distinct": len(set(got)), "fixture_rows": len(want)})
    assert restart[0] == "ok" and part1[0] == "ok" and part2[0] == "ok", (restart, part1, part2)
    assert sorted(got) == want                                # every row once: no re-read, no skip
    assert _meta_without_prop(src, v_alter) == _meta_without_prop(src, meta_v)
    assert _config_at(src, v_alter)[PROP] == "false"


def test_l5b_the_jobs_silver_query_through_the_alter_of_every_table(spark: SparkSession,
                                                                   tmp_path: Path) -> None:
    """Mine (M6): the live change ALTERs every table, then the live job's silver query
    resumes. Same here with the job's own code (V7's pattern), judged by verify's rules."""
    s = _cfg(tmp_path / "lake")
    manifest = tmp_path / "run.json"
    manifest.write_text(json.dumps(FIXTURE["manifest"]), encoding="utf-8")
    with _session_conf(spark, DEFAULT_KEY, None):             # every table made as the live
        _append(spark, s, fixture_df(spark, PARTS[0]))        # ones were: bronze here, and
        mode0 = _stream(spark, s)                             # the silver job's 6 tables
    state0 = read_checkpoint_state(s.checkpoint_path)
    off0 = _newest_offset(s.checkpoint_path)
    tables = sorted(str(p.parent) for p in (tmp_path / "lake").rglob("_delta_log"))
    assert len(tables) == 7 and not any(PROP in _config_at(t, 0) for t in tables), tables
    before = {t: _newest_meta_version(t) for t in tables}
    for t in tables:
        _alter_off(spark, t)
    after = {t: dl.current_version(t) for t in tables}
    restart = _outcome(lambda: _stream(spark, s))             # no new data
    state1 = read_checkpoint_state(s.checkpoint_path)
    off1 = _newest_offset(s.checkpoint_path)
    _append(spark, s, fixture_df(spark, PARTS[1]))
    part1 = _outcome(lambda: _stream(spark, s))
    _append(spark, s, fixture_df(spark, PARTS[2]))
    part2 = _outcome(lambda: _stream(spark, s))
    rules, rep, _ = check(spark, s, manifest) if part2[0] == "ok" else (None, None, None)
    changed = {Path(t).relative_to(tmp_path / "lake").as_posix():
               _meta_without_prop(t, after[t]) != _meta_without_prop(t, before[t])
               for t in tables}
    print("L5b", {"mode_part0": mode0, "state_before_alter": state0,
                  "offset_before_alter": off0,
                  "altered": {Path(t).relative_to(tmp_path / "lake").as_posix(): after[t]
                              for t in tables},
                  "restart_no_data": restart, "state_after_restart": state1,
                  "offset_after_restart": off1, "part1": part1, "part2": part2,
                  "failing_rules": rules, "metadata_changed_besides_the_key": changed,
                  "verdicts": rep["dlq"].get("verdicts") if rep else None})
    assert restart[0] == "ok" and part1[0] == "ok" and part2[0] == "ok", (restart, part1, part2)
    assert rules == set(), rules
    assert not any(changed.values()), changed
    assert all(_config_at(t, after[t])[PROP] == "false" for t in tables)


# --- L4 --------------------------------------------------------------------------------------

def _rows(spark: SparkSession, n: int) -> Any:
    """A small frame in the shape of a gold result table's write."""
    return spark.createDataFrame([(i, f"m-{i}") for i in range(n)], "match_id BIGINT, label STRING")


def _spark_prop(spark: SparkSession, t: str) -> str | None:
    return (spark.sql(f"DESCRIBE DETAIL delta.`{t}`").first()["properties"] or {}).get(PROP)


def test_l4_the_session_default_reaches_every_create_path_and_an_overwrite_keeps_it(
        spark: SparkSession, tmp_path: Path) -> None:
    assert DEFAULT_KEY == LOG_CLEANUP_DEFAULT_CONF and DELTA_CONF[DEFAULT_KEY] == "false"
    assert spark.conf.get(DEFAULT_KEY) == "false"            # conftest builds from DELTA_CONF
    s = _cfg(tmp_path / "lake")
    g = GoldJobConfig(s)
    # every create path of ours, as the job, gold and replay run it
    kafka = spark.createDataFrame([], KAFKA_SCHEMA)
    ensure_bronze_table(spark, s.bronze_path, bronze_schema(kafka))   # createIfNotExists
    ensure_silver_tables(spark, s)                           # createIfNotExists, 6 tables
    gd._ensure_runs_table(spark, g)                          # createIfNotExists
    gd._overwrite(_rows(spark, 3), g.match_results_path, 1)  # a DataFrame overwrite creates
    gd._overwrite(_rows(spark, 3), g.champion_patch_stats_path, 1)   # gold's result tables
    made = {"bronze": s.bronze_path, **silver_tables(s), **gd.log_protected_tables(g)}
    assert sorted(made) == sorted(mr.TABLES)                 # the 10 tables of log-check
    v0 = {n: _config_at(t, 0).get(PROP) for n, t in made.items()}
    by_spark = {n: _spark_prop(spark, t) for n, t in made.items()}
    report = {n: lp.table_report(t)["protected"] for n, t in made.items()}
    # a property set at creation wins over the default (C2: the pins that need cleanup on)
    explicit = str(tmp_path / "explicit")
    _create(spark, explicit, "true")                         # asserts version 0 says "true"
    # an existing table does not get the default: made without it, then appended to
    old = str(tmp_path / "old")
    with _session_conf(spark, DEFAULT_KEY, None):
        _put(spark, old, 0)
    _put(spark, old, 1)
    old_props = {"v0": _config_at(old, 0).get(PROP), "json_log": lp.table_properties(old).get(PROP),
                 "spark": _spark_prop(spark, old), "unprotected": lp.unprotected({"old": old})}
    # gold's overwrite of an existing protected table (owner, 2026-12-18): a table made as
    # the live gold tables were (no property), protected by the ALTER as in S1.1, then
    # overwritten by gold's own _overwrite with the default unset and with it "true", so
    # the value can only come from the table itself
    gl = str(tmp_path / "gold_like")
    with _session_conf(spark, DEFAULT_KEY, None):
        gd._overwrite(_rows(spark, 3), gl, 1)                # version 0
    gl_v0 = _config_at(gl, 0).get(PROP)
    _alter_off(spark, gl)                                    # version 1
    runs: dict[str, Any] = {}
    for run_id, default, n in ((2, None, 2), (3, "true", 4)):
        with _session_conf(spark, DEFAULT_KEY, default):
            gd._overwrite(_rows(spark, n), gl, run_id)
        v = dl.current_version(gl)
        runs[f"run {run_id}, default {default}"] = {
            "version": v, "txn_version": gd.version_of_txn(gl, run_id),
            "commit_has_metadata": _metadata(gl, v) is not None,
            "operation": [a["commitInfo"]["operation"] for a in _actions(gl, v)
                          if "commitInfo" in a],
            "json_log": lp.table_properties(gl).get(PROP), "spark": _spark_prop(spark, gl),
            "rows": spark.read.format("delta").load(gl).count()}
    with _session_conf(spark, DEFAULT_KEY, "true"):          # a table the default created
        gd._overwrite(_rows(spark, 5), g.match_results_path, 2)
    mr_after = {"json_log": lp.table_properties(g.match_results_path).get(PROP),
                "spark": _spark_prop(spark, g.match_results_path),
                "rows": spark.read.format("delta").load(g.match_results_path).count()}
    print("L4", {"version_0": v0, "spark": by_spark, "protected_by_log_check": report,
                 "explicit_v0": _config_at(explicit, 0).get(PROP), "existing_table": old_props,
                 "gold_like_v0": gl_v0, "gold_like_overwrites": runs,
                 "match_results_overwrite_2": mr_after})
    assert v0 == dict.fromkeys(made, "false"), v0
    assert by_spark == dict.fromkeys(made, "false"), by_spark
    assert all(report.values()), report
    assert old_props == {"v0": None, "json_log": None, "spark": None,
                         "unprotected": {"old": f"{PROP} is not set"}}, old_props
    assert gl_v0 is None
    for name, r in runs.items():
        assert (r["json_log"], r["spark"], r["operation"]) == ("false", "false", ["WRITE"]), name
        assert r["txn_version"] == r["version"]
    assert [r["rows"] for r in runs.values()] == [2, 4]      # each overwrite replaced the rows
    assert mr_after == {"json_log": "false", "spark": "false", "rows": 5}, mr_after


# --- L6 --------------------------------------------------------------------------------------

def test_l6_our_readers_after_a_real_cleanup(spark: SparkSession, tmp_path: Path,
                                             monkeypatch: pytest.MonkeyPatch) -> None:
    """L1's table, at silver's place in a lake (rule #6 reads tables by name): Delta itself
    deleted JSON 0-19 and checkpoint 10. Until now these readers saw hand-made gaps only."""
    paths = mr.Paths(tmp_path / "data")
    t = str(paths.table("silver"))
    base = time.time() - 40 * DAY
    obs = _aged_table(spark, t, lambda v: base + v)          # cleanup on at creation (C2)
    assert obs["after"]["json"] == list(range(20, 31)), obs["after"]
    assert obs["after"]["checkpoint"] == [20, 30], obs["after"]
    monkeypatch.setattr(silver_checks.spark_rest, "newest_merge_scan",   # as the unit tests:
                        lambda ui: MergeScan(7, "MERGE", 1, 1))       # a scan, so it reads the log
    record = {"batch_id": 30, "merge_skipped": False, "inserted_this_attempt": 0,
              "merge_lo": "2026-11-01", "merge_hi": "2026-11-02"}
    pinned, listed = {"silver": {"control": 25}}, {"silver": ["part-x.snappy.parquet"]}
    approved = {"tables": {"silver": {"paths": listed["silver"]}}}
    out = {
        "read_commits": _outcome(lambda: dl.read_commits(Path(t))),
        "rule6_check_pinned": _outcome(lambda: mr.check_pinned(paths, paths.lake, pinned,
                                                               listed)),
        "rule6_before_a_real_vacuum": _outcome(lambda: mr.vacuum_rule6(
            paths, ["silver"], approved, pinned, time.time())),
        "merge_scan_evidence": _outcome(lambda: silver_checks.merge_scan_evidence(
            "http://ui", Path(t), [record])),
        "latest_txn_in_commits": _outcome(lambda: dl.latest_txn_in_commits(t, "q-1")),
        "table_state": _outcome(lambda: fc.table_state(Path(t))),
        "log_check": _outcome(lambda: lp.table_report(t)),
        "start_up_check": _outcome(lambda: lp.unprotected({"silver": t})),
    }
    print("L6", out)
    assert out["read_commits"][0] == "DeltaLogError", out["read_commits"]
    assert "JSON commit 0 is missing" in out["read_commits"][1]
    report, conflicts = mr.check_pinned(paths, paths.lake, pinned, listed)
    assert list(report["silver"]["conflicts"]) == ["not checkable"], report
    assert conflicts and conflicts[0].startswith("silver: not checkable:"), conflicts
    assert out["rule6_before_a_real_vacuum"][0] == "Refused", out
    assert "rule #6: silver:" in out["rule6_before_a_real_vacuum"][1]
    ev = out["merge_scan_evidence"]
    assert ev[0] == "ok" and ev[1]["measured"] is False, ev
    assert "JSON commit 0 is missing" in ev[1]["reason"], ev
    assert out["latest_txn_in_commits"] == ("ok", (None, False)), out
    with pytest.raises(ValueError, match="JSON commit 0 is missing"):
        fc.table_state(Path(t))
    rep = out["log_check"][1]
    assert (rep["complete"], rep["protected"], rep["newest"]) == (False, False, 30), rep
    assert "no metaData" in out["start_up_check"][1]["silver"], out


# --- the start-up checks of the job, gold and replay (D4.1) ---------------------------------------

def test_startup_checks_refuse_an_unprotected_table_before_any_write(
        spark: SparkSession, tmp_path: Path) -> None:
    live = {n: f"/data/lake/{rel}" for n, rel in mr.TABLES.items()}
    for got in (silver_tables(SilverJobConfig()), rp.log_protected_tables(SilverJobConfig())):
        assert {n: live[n] for n in got} == got              # log-check's names and paths
    s = _cfg(tmp_path / "lake")
    g = GoldJobConfig(s)
    kafka = spark.createDataFrame([], KAFKA_SCHEMA)
    b = BronzeJobConfig(table_path=s.bronze_path, checkpoint_path=str(tmp_path / "cp_bronze"),
                        status_path="")
    with _session_conf(spark, DEFAULT_KEY, None):            # made as the live tables were
        ensure_bronze_table(spark, s.bronze_path, bronze_schema(kafka))
        ensure_silver_tables(spark, s)
        gd._ensure_runs_table(spark, g)
        gd._overwrite(_rows(spark, 2), g.match_results_path, 1)   # champion_patch_stats: none
    tables = {"bronze": s.bronze_path, **silver_tables(s), **gd.log_protected_tables(g)}

    def versions() -> dict[str, int | None]:
        return {n: (lp.log_versions(t) or [None])[-1] for n, t in tables.items()}

    before = versions()
    req = rp.ReplayRequest("rp-l4", 2, ("bad_enum",))
    errors: dict[str, str] = {}
    with pytest.raises(BronzeStartupError, match="^bronze refuses to start") as e:
        prepare_bronze(spark, b, kafka)
    errors["bronze"] = str(e.value)
    with pytest.raises(SilverStartupError, match="^silver refuses to start") as e:
        prepare_silver(spark, s)
    errors["silver"] = str(e.value)
    with pytest.raises(gd.GoldRefused, match="^gold refuses to start") as e:
        gd.run_gold(spark, g, None)
    errors["gold"] = str(e.value)
    lease.acquire(s.lease_path, req.replay_id)
    try:
        with pytest.raises(rp.ReplayRefused, match="^replay refuses to start") as e:
            rp.run_replay(spark, s, req)
        errors["replay"] = str(e.value)
    finally:
        lease.release(s.lease_path, req.replay_id)
    after_refusals = versions()
    # then as make log-protect does, except one table set to "true": still refused
    for t in tables.values():
        if lp.has_log(t):
            _alter_off(spark, t)
    spark.sql(f"ALTER TABLE delta.`{s.dlq_path}` SET TBLPROPERTIES ('{PROP}' = 'true')").collect()
    with pytest.raises(SilverStartupError) as e:
        prepare_silver(spark, s)
    errors["silver, dlq true"] = str(e.value)
    _alter_off(spark, s.dlq_path)
    passed = {"bronze": _outcome(lambda: prepare_bronze(spark, b, kafka)),
              "silver": _outcome(lambda: prepare_silver(spark, s)),
              "gold": _outcome(lambda: gd.run_gold(spark, g, None))}
    lease.acquire(s.lease_path, req.replay_id)
    try:
        passed["replay"] = _outcome(lambda: rp.run_replay(spark, s, req))
    finally:
        lease.release(s.lease_path, req.replay_id)
    print("startup checks", {"versions": before, "refusals": errors, "after_alter": passed})
    assert after_refusals == before, (before, after_refusals)       # nothing written
    assert before["champion_patch_stats"] is None
    assert f"(bronze: {PROP} is not set)" in errors["bronze"]
    assert "on 6 table(s)" in errors["silver"]
    assert all(f"{n}: {PROP} is not set" in errors["silver"] for n in silver_tables(s))
    assert "on 2 table(s)" in errors["gold"] and "champion_patch_stats" not in errors["gold"]
    assert all(f"{n}: {PROP} is not set" in errors["gold"] for n in ("gold_runs",
                                                                     "match_results"))
    assert "on 4 table(s)" in errors["replay"]
    assert all(f"{n}: {PROP} is not set" in errors["replay"] for n in rp.log_protected_tables(s))
    assert f"on 1 table(s) it writes (dlq: {PROP} is 'true')" in errors["silver, dlq true"]
    assert passed["bronze"][0] == "ok" and passed["silver"][0] == "ok", passed
    assert passed["gold"][0] == "GoldRefused" and "no recorded cut" in passed["gold"][1]
    assert passed["replay"][0] == "ReplayRefused" and "no committed batch" in passed["replay"][1]
