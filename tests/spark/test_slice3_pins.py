"""Phase 3 slice 3, step 1: pin what the replay plan relies on (plan section 8, step 1).

Like test_phase3_pins.py (slice 0): each test pins one Spark/Delta answer before any
replay code depends on it. If a pin contradicts the plan, slice 3 STOPs (D3.8).

    U1  `spark.databricks.delta.commitInfo.userMetadata` is written into the commitInfo
        of an insert-only MERGE commit and of an append commit, and is absent again once
        the conf is unset (R12h: "every commit between the replay's cuts is the
        replay's").
    U2  time travel (`versionAsOf`) reads an older version of an append-only table after
        later appends and MERGEs, and two time-travelled reads anti-join as R12g needs
        (D_open at the replay's before cut).
    U3  a local SparkSession's own REST endpoint gives the driver's
        peakMemoryMetrics.JVMHeapMemory while the session runs (the spark-batch heap
        peak, plan 2.4).
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from common import delta_log as dl  # noqa: E402
from common import spark_rest  # noqa: E402

USER_METADATA_CONF = "spark.databricks.delta.commitInfo.userMetadata"
SCHEMA = "k string, v int"


def _new_table(spark: SparkSession, path: Path) -> str:
    from delta.tables import DeltaTable

    p = str(path)
    (DeltaTable.createIfNotExists(spark).location(p).addColumns(
        spark.createDataFrame([], SCHEMA).schema)
     .property("delta.appendOnly", "true").execute())
    return p


def _merge_insert_only(spark: SparkSession, p: str, rows: list[tuple[str, int]]) -> None:
    from delta.tables import DeltaTable

    src = spark.createDataFrame(rows, SCHEMA)
    (DeltaTable.forPath(spark, p).alias("t").merge(src.alias("s"), "t.k = s.k")
     .whenNotMatchedInsertAll().execute())


def _commit_info(p: str, version: int) -> dict[str, Any]:
    infos = [a["commitInfo"] for a in dl.read_commit(p, version) if "commitInfo" in a]
    assert len(infos) == 1, f"version {version}: {len(infos)} commitInfo actions"
    return infos[0]


def test_u1_user_metadata_is_written_on_merge_and_append_commits(
        spark: SparkSession, tmp_path: Path) -> None:
    p = _new_table(spark, tmp_path / "t")
    v_create = dl.current_version(p)
    spark.conf.set(USER_METADATA_CONF, "replay:r1")
    try:
        _merge_insert_only(spark, p, [("a", 1), ("b", 2)])
        v_merge = dl.current_version(p)
        spark.createDataFrame([("c", 3)], SCHEMA).write.format("delta").mode("append").save(p)
        v_append = dl.current_version(p)
    finally:
        spark.conf.unset(USER_METADATA_CONF)
    spark.createDataFrame([("d", 4)], SCHEMA).write.format("delta").mode("append").save(p)
    v_plain = dl.current_version(p)
    _merge_insert_only(spark, p, [("e", 5)])
    v_plain_merge = dl.current_version(p)

    assert [v_merge, v_append, v_plain, v_plain_merge] == [v_create + i for i in (1, 2, 3, 4)]
    merge_info = _commit_info(p, v_merge)
    print(f"U1 merge commitInfo: operation={merge_info.get('operation')} "
          f"userMetadata={merge_info.get('userMetadata')!r}")
    assert merge_info.get("operation") == "MERGE"
    assert merge_info.get("userMetadata") == "replay:r1"
    assert _commit_info(p, v_append).get("userMetadata") == "replay:r1"
    # Unset: no userMetadata key at all (the stream never sets it, so its commits differ).
    assert "userMetadata" not in _commit_info(p, v_plain)
    assert "userMetadata" not in _commit_info(p, v_plain_merge)


def test_u1_a_merge_that_inserts_nothing_still_commits_nothing_with_user_metadata(
        spark: SparkSession, tmp_path: Path) -> None:
    """The replay's re-run (same id, rows already present) must leave no commit (4.3)."""
    p = _new_table(spark, tmp_path / "t")
    _merge_insert_only(spark, p, [("a", 1)])
    v = dl.current_version(p)
    spark.conf.set(USER_METADATA_CONF, "replay:r1")
    try:
        _merge_insert_only(spark, p, [("a", 1)])
    finally:
        spark.conf.unset(USER_METADATA_CONF)
    assert dl.current_version(p) == v


def test_u2_time_travel_reads_an_older_version_and_anti_joins(
        spark: SparkSession, tmp_path: Path) -> None:
    dlq = _new_table(spark, tmp_path / "dlq")
    res = _new_table(spark, tmp_path / "res")
    _merge_insert_only(spark, dlq, [("a", 1), ("b", 1), ("c", 1)])
    _merge_insert_only(spark, res, [("a", 1)])
    cut = {"dlq": dl.current_version(dlq), "res": dl.current_version(res)}
    # After the cut: one more DLQ row and one more resolution (a replay resolving b).
    spark.createDataFrame([("d", 1)], SCHEMA).write.format("delta").mode("append").save(dlq)
    _merge_insert_only(spark, res, [("b", 1)])

    def at(p: str, v: int):  # noqa: ANN202
        return spark.read.format("delta").option("versionAsOf", v).load(p)

    d_open_before = {r.k for r in at(dlq, cut["dlq"]).join(at(res, cut["res"]), "k",
                                                            "left_anti").collect()}
    d_open_now = {r.k for r in spark.read.format("delta").load(dlq).join(
        spark.read.format("delta").load(res), "k", "left_anti").collect()}
    assert d_open_before == {"b", "c"}
    assert d_open_now == {"c", "d"}


def test_u3_the_session_rest_endpoint_gives_the_driver_heap_peak(
        spark: SparkSession) -> None:
    ui = spark.sparkContext.uiWebUrl
    assert ui, "the Spark UI is off: no REST endpoint"
    spark.range(0, 200_000).selectExpr("id % 7 AS k").groupBy("k").count().collect()
    app = spark.sparkContext.applicationId
    deadline = time.monotonic() + 60
    heap = None
    waited = 0.0
    start = time.monotonic()
    while time.monotonic() < deadline:
        execs = spark_rest.get_json(f"{ui}/api/v1/applications/{app}/executors")
        driver = [e for e in execs if e.get("id") == "driver"]
        heap = ((driver[0].get("peakMemoryMetrics") or {}).get("JVMHeapMemory")
                if driver else None)
        if heap:
            break
        time.sleep(1)
    waited = time.monotonic() - start
    print(f"U3 ui={ui} driver JVMHeapMemory peak={heap} after {waited:.1f} s of polling")
    assert heap is not None and heap > 0
