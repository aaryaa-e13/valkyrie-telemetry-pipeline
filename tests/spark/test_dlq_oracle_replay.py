"""Phase 3 slice 3: verify after a real replay, the tampers T1-T8, and R12's scope.

Runs inside the Spark image (make test-spark SPARK_TESTS=tests/spark/test_dlq_oracle_replay.py).
These were sections 6 and 7 of test_dlq_oracle.py until 27 December 2026. A file of their own gives
them a JVM of their own: together the 31 tests filled its memory (WHAT_BROKE, Phase 10c)."""

from __future__ import annotations

import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common.manifest_reader import load_manifest  # noqa: E402
from streaming.config import SilverJobConfig  # noqa: E402
from tests.spark.dlq_helpers import _cfg  # noqa: E402
from tests.spark.test_dlq_oracle import (  # noqa: E402
    _bad,
    _sql,
    check,
    v4,  # noqa: F401 (a fixture)
    v4base,  # noqa: F401 (a fixture)
)

# --- 6. slice 3: verify after a real replay, and the tampers T1-T8 (plan 6.3) -------------
#
# The lake: the v4 fixture run + replay rp-1 (target v2, reasons bad_enum): the new_region
# match moves to silver (batch 0 is the snapshot, wm NULL, so nothing goes to late).

def _replay(spark: SparkSession, cfg: SilverJobConfig, rid: str = "rp-1",
            **kw: Any) -> dict[str, Any]:
    from streaming import lease
    from streaming import replay as rp

    lease.acquire(cfg.lease_path, rid)
    try:
        return rp.run_replay(spark, cfg, rp.ReplayRequest(rid, 2, ("bad_enum",)), **kw)
    finally:
        if lease.read(cfg.lease_path) is not None:
            lease.force_release(cfg.lease_path)


def _region_ids(path: Path) -> set[str]:
    bd = load_manifest(path).bad_data
    assert bd is not None and bd.bad_events is not None
    return {e for e, b in bd.bad_events.items() if b.kind == "new_region"}


@pytest.fixture(scope="module")
def v4rbase(spark: SparkSession, v4base: Path,  # noqa: F811
            tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("v4r") / "lake"
    shutil.copytree(v4base, root)
    assert _replay(spark, _cfg(root))["status"] == "completed"
    return root


@pytest.fixture
def v4r(v4rbase: Path, tmp_path: Path) -> Iterator[tuple[SilverJobConfig, Path]]:
    shutil.copytree(v4rbase, tmp_path / "lake")
    yield _cfg(tmp_path / "lake"), tmp_path / "lake" / "run.json"


def test_after_a_real_replay_every_rule_passes(spark: SparkSession, v4r: Any) -> None:
    cfg, path = v4r
    rules, rep, notes = check(spark, cfg, path)
    assert rules == set(), notes
    dl, region = rep["dlq"], _region_ids(path)
    for r in ("R8", "R9", "R10a", "R10b", "R10c", "R10d", "R11", "R12", "R14"):
        assert dl["verdicts"][r] == "PASS", (r, dl["verdicts"][r])
    assert (dl["r12"]["replays"], dl["r12"]["replay_ids"],
            dl["r12"]["resolutions_by_replay"]) == (1, ["rp-1"], len(region))
    # R2 replay-aware: the replayed ids are expected in S ∪ L now.
    m = load_manifest(path)
    assert m.bad_data is not None
    assert rep["expected_dlq_ids_resolved"] == len(region)
    assert rep["expected_unique_ids"] == (len(m.event_ids) - m.bad_data.expected_dlq_count
                                          + len(region))
    assert (rep["missing_ids"], rep["dlq_ids_in_accepted"]) == (0, 0)
    # R11 re-judged the resolved rows under v2; R9 and R14 read the replay's cut.
    assert dl["r11"]["resolved_rows_rejudged"] == len(region)
    assert dl["cut_source"] == "replay rp-1"
    replays = spark.read.format("delta").load(cfg.replays_path).where("phase = 'completed'")
    c = replays.first()
    assert dl["cut"] == {"silver": c["silver_version"], "late": c["late_version"],
                         "dlq": c["dlq_version"], "resolutions": c["resolutions_version"]}
    assert dl["r14"]["d_open_ids"] == load_manifest(path).bad_data.expected_by_key_kind[
        "id"] - len(region)


def test_t1_drop_the_completed_row(spark: SparkSession, v4r: Any) -> None:
    cfg, path = v4r
    _sql(spark, cfg.replays_path, "DELETE FROM {t} WHERE phase = 'completed'")
    rules, rep, notes = check(spark, cfg, path)
    assert rules == {"R12"}, notes
    assert rep["dlq"]["r12"]["R12a"]["violations"] == 1


def test_t2_flip_one_resolved_to(spark: SparkSession, v4r: Any) -> None:
    cfg, path = v4r
    key = f"id:{sorted(_region_ids(path))[0]}"
    _sql(spark, cfg.resolutions_path,
         f"UPDATE {{t}} SET resolved_to = 'late' WHERE dlq_key = '{key}'")
    rules, rep, notes = check(spark, cfg, path)
    assert rules == {"R12"}, notes
    assert rep["dlq"]["r12"]["R12c"]["violations"] >= 1


def test_t3_move_one_replayed_on_time_row_to_late(spark: SparkSession, v4r: Any) -> None:
    cfg, path = v4r
    eid = sorted(_region_ids(path))[0]
    row = spark.read.format("delta").load(cfg.table_path).where(f"event_id = '{eid}'")
    late = spark.read.format("delta").load(cfg.late_path)
    moved = row.withColumn("watermark_used", F.lit(None).cast("timestamp")) \
        .withColumn("lag_behind_wm_ms", F.lit(None).cast("long")).select(*late.columns)
    moved.write.format("delta").mode("append").save(cfg.late_path)
    _sql(spark, cfg.table_path, f"DELETE FROM {{t}} WHERE event_id = '{eid}'")
    rules, rep, notes = check(spark, cfg, path)
    assert rules == {"R6a", "R12"}, notes
    assert rep["dlq"]["r12"]["R12d"]["violations"] >= 1


def test_t4_resolve_a_still_failing_row_and_insert_it(spark: SparkSession, v4r: Any) -> None:
    cfg, path = v4r
    b = _bad(path, lambda b: b.kind != "new_region" and b.expected_class == "dlq"
             and b.expected_code == "bad_enum" and b.expected_key_kind == "id")
    d = spark.read.format("delta").load(cfg.dlq_path).where(
        f"dlq_key = 'id:{b.event_id}'").first()
    s = spark.read.format("delta").load(cfg.table_path)
    row = s.where("size(quality_flags) = 0 AND origin IS NULL").first().asDict()
    row.update(event_id=b.event_id, kafka_partition=d["kafka_partition"],
               kafka_offset=d["kafka_offset"], silver_query_id=d["silver_query_id"],
               silver_batch_id=d["silver_batch_id"], origin="replay", replay_id="rp-1")
    spark.createDataFrame([row], s.schema).write.format("delta").mode("append").save(
        cfg.table_path)
    res = spark.read.format("delta").load(cfg.resolutions_path)
    r = res.where("resolved_by = 'replay'").first().asDict()
    r.update(dlq_key=f"id:{b.event_id}", event_id=b.event_id, resolved_to="silver")
    spark.createDataFrame([r], res.schema).write.format("delta").mode("append").save(
        cfg.resolutions_path)
    rules, rep, notes = check(spark, cfg, path)
    assert rules == {"R11", "R12"}, notes
    assert rep["dlq"]["r12"]["R12g"]["violations"] >= 1


def test_t5_remove_one_resolution_and_its_row(spark: SparkSession, v4r: Any) -> None:
    cfg, path = v4r
    eid = sorted(_region_ids(path))[0]
    _sql(spark, cfg.resolutions_path, f"DELETE FROM {{t}} WHERE event_id = '{eid}'")
    _sql(spark, cfg.table_path, f"DELETE FROM {{t}} WHERE event_id = '{eid}'")
    rules, rep, notes = check(spark, cfg, path)
    assert rules == {"R12"}, notes
    r12 = rep["dlq"]["r12"]
    assert r12["R12b"]["violations"] >= 1 and r12["R12g"]["violations"] >= 1


def test_t6_edit_the_completed_after_counts(spark: SparkSession, v4r: Any) -> None:
    cfg, path = v4r
    t = spark.read.format("delta").load(cfg.replays_path)
    row = t.where("phase = 'completed'").first().asDict()
    row["counts"] = {**row["counts"], "after:silver_rows": row["counts"]["after:silver_rows"] + 1}
    _sql(spark, cfg.replays_path, "DELETE FROM {t} WHERE phase = 'completed'")
    spark.createDataFrame([row], t.schema).write.format("delta").mode("append").save(
        cfg.replays_path)
    rules, rep, notes = check(spark, cfg, path)
    assert rules == {"R12"}, notes
    assert rep["dlq"]["r12"]["R12b"]["violations"] >= 1


def test_t7_another_writer_commits_to_silver_between_the_cuts(
        spark: SparkSession, v4: Any) -> None:  # noqa: F811
    """Written out before the run: R12 (h: a commit without replay:rp-1; b: |S| grew by one
    more than to_silver), plus the foreign row's own effects: a new id that bronze does not
    have (not_in_bronze) and one more silver row of a batch <= C (balance). Its Kafka
    offset is not the run's, so R10d/R11 do not see it."""
    from streaming import replay as rp

    cfg, path = v4

    def write(step: str) -> None:
        if step != "started":
            return
        meta = spark.conf.get(rp.USER_METADATA_CONF, None)
        spark.conf.unset(rp.USER_METADATA_CONF)
        s = spark.read.format("delta").load(cfg.table_path)
        row = s.where("size(quality_flags) = 0").first().asDict()
        row.update(event_id="foreign-t7", kafka_offset=90_000)
        spark.createDataFrame([row], s.schema).write.format("delta").mode("append").save(
            cfg.table_path)
        if meta is not None:
            spark.conf.set(rp.USER_METADATA_CONF, meta)

    assert _replay(spark, cfg, after_step=write)["status"] == "completed"
    rules, rep, notes = check(spark, cfg, path)
    assert rules == {"R12", "balance", "not_in_bronze"}, notes
    assert rep["dlq"]["r12"]["R12h"]["violations"] == 1


def test_t8_a_control_row_whose_cut_is_not_ordered(spark: SparkSession, v4r: Any) -> None:
    cfg, path = v4r
    c = spark.read.format("delta").load(cfg.control_path)
    row = c.orderBy(F.col("silver_version").desc()).first().asDict()
    # Ahead of the replay's cut in silver, behind it in resolutions (the replay wrote
    # resolutions after version 0, so its cut has resolutions >= 1).
    row.update(silver_query_id="q-fake", silver_version=row["silver_version"] + 50,
               resolutions_version=0)
    spark.createDataFrame([row], c.schema).write.format("delta").mode("append").save(
        cfg.control_path)
    rules, rep, notes = check(spark, cfg, path)
    assert rules == {"R12"}, notes
    assert rep["dlq"]["r12"]["R12i"]["violations"] >= 1


# --- 7. slice 3 part 2: R12 scope (option b) on the real replayed lake --------------------

def _state_of(rep: dict[str, Any]) -> dict[str, Any]:
    """The state the host would record from this report (common/r12_state.py)."""
    from common import r12_state

    cand = r12_state.candidate({"silver": rep})
    assert cand is not None
    return {"version": 1, "recorded_at": "t", "manifest": "m", **cand}


def test_scope_the_state_skips_b_g_h_and_the_lake_wide_parts_still_run(
        spark: SparkSession, v4r: Any) -> None:
    cfg, path = v4r
    rules, rep, notes = check(spark, cfg, path, {"mode": "all"})
    r12 = rep["dlq"]["r12"]
    assert rules == set() and r12["heavy_checked"] == ["rp-1"], notes
    c = spark.read.format("delta").load(cfg.replays_path).where("phase = 'completed'").first()
    assert r12["state_candidate"] == {"replay_id": "rp-1", "cut": {
        "silver": c["silver_version"], "late": c["late_version"], "dlq": c["dlq_version"],
        "resolutions": c["resolutions_version"]}}
    state = _state_of(rep)
    rules, rep, notes = check(spark, cfg, path, {"mode": "default", "state": state})
    r12 = rep["dlq"]["r12"]
    assert rules == set(), notes
    assert (r12["heavy_checked"], r12["scope"]["skipped"]) == ([], ["rp-1"])
    assert rep["dlq"]["verdicts"]["R12"] == "PASS"
    # T3 (a replayed on-time row moved to late) is still found: R12d is lake-wide.
    eid = sorted(_region_ids(path))[0]
    row = spark.read.format("delta").load(cfg.table_path).where(f"event_id = '{eid}'")
    late = spark.read.format("delta").load(cfg.late_path)
    row.withColumn("watermark_used", F.lit(None).cast("timestamp")) \
        .withColumn("lag_behind_wm_ms", F.lit(None).cast("long")).select(*late.columns) \
        .write.format("delta").mode("append").save(cfg.late_path)
    _sql(spark, cfg.table_path, f"DELETE FROM {{t}} WHERE event_id = '{eid}'")
    rules, rep, notes = check(spark, cfg, path, {"mode": "default", "state": state})
    assert rules == {"R6a", "R12"} and rep["dlq"]["r12"]["R12d"]["violations"] >= 1, notes


def test_scope_t5_after_the_state_is_only_found_by_all_replays(
        spark: SparkSession, v4r: Any) -> None:
    """The trade-off, written down: a tamper only R12b/g can see (T5: one resolution and
    its row removed), made after rp-1 was verified, passes the default scope and fails
    --all-replays (and --replay-id rp-1)."""
    cfg, path = v4r
    _, rep, _ = check(spark, cfg, path, {"mode": "all"})
    state = _state_of(rep)
    eid = sorted(_region_ids(path))[0]
    _sql(spark, cfg.resolutions_path, f"DELETE FROM {{t}} WHERE event_id = '{eid}'")
    _sql(spark, cfg.table_path, f"DELETE FROM {{t}} WHERE event_id = '{eid}'")
    rules, _, notes = check(spark, cfg, path, {"mode": "default", "state": state})
    assert rules == set(), notes
    for scope in ({"mode": "all"}, {"mode": "replay-id", "replay_id": "rp-1"}):
        rules, rep, notes = check(spark, cfg, path, scope)
        r12 = rep["dlq"]["r12"]
        assert rules == {"R12"}, (scope, notes)
        assert r12["R12b"]["violations"] >= 1 and r12["R12g"]["violations"] >= 1


def test_scope_a_foreign_state_or_unknown_replay_id(spark: SparkSession, v4r: Any) -> None:
    cfg, path = v4r
    foreign = {"version": 1, "replay_id": "rp-other", "recorded_at": "t", "manifest": "m",
               "cut": {"silver": 1, "late": 1, "dlq": 1, "resolutions": 1}}
    rules, rep, notes = check(spark, cfg, path, {"mode": "default", "state": foreign})
    r12 = rep["dlq"]["r12"]
    assert rules == set() and r12["heavy_checked"] == ["rp-1"], notes
    assert "not a completed replay of this lake" in r12["scope"]["note"]
    _, rep, _ = check(spark, cfg, path, {"mode": "replay-id", "replay_id": "rp-9"})
    assert rep["dlq"]["verdicts"]["R12"].startswith("not checkable: --replay-id rp-9")
