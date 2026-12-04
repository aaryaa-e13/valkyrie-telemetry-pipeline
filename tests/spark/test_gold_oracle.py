"""Phase 3 slice 4: R13 (verify's gold check) on a real lake, clean and tampered.

Runs inside the Spark image (make test-spark SPARK_TESTS=tests/spark/test_gold_oracle.py).
The base lake (built once, copied per test): the slice 2 fixture run through the real
stream, gold run 1, a replay of its SEA match (rp-1), gold run 2. Expected failing sets
were fixed in the slice 4 plan (5.4) before this code:

    T1 drop run 2's completed row                                  {R13}: a
    T2 match_results rewritten (one winner flipped, no txn), run 2 points at it
                                                                   {R13}: c, f
    T3 the same for champion_patch_stats with one row dropped      {R13}: d, e, f
    T4 run 2's cut gets dlq_version + 1 (a real later DLQ version no cut records;
       a metadata-only commit, so no row changes)
                                                                   {R13}: b
    T5 a second completed row for run 2                            {R13}: a
    T6 run 2's x_counts edited                                     {R13}: e
    T7 one more overwrite of match_results, same rows, no txn      {R13}: g

The tampers touch only gold tables (T4 also adds one metadata-only DLQ commit): every other rule
reads tables whose versions the tamper leaves unchanged, which each test asserts; the
clean lake and T4 also run the full silver verify (R4-R12, R14 PASS).
"""

from __future__ import annotations

import json
import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from common import delta_log as dl  # noqa: E402
from streaming import gold as gd  # noqa: E402
from streaming import lease  # noqa: E402
from streaming import oracle_gold as ogd  # noqa: E402
from streaming import replay as rp  # noqa: E402
from streaming.config import GoldJobConfig  # noqa: E402
from streaming.verify_manifest import evaluate_gold, gold_section  # noqa: E402
from tests.spark.dlq_helpers import _cfg  # noqa: E402
from tests.spark.test_dlq_oracle import (  # noqa: E402
    FIXTURE,
    MESSAGES,
    _append,
    _run_stream,
    check,
    fixture_df,
)

OTHER = ("table_path", "late_path", "dlq_path", "resolutions_path", "replays_path",
         "control_path", "bronze_path")


@pytest.fixture(scope="module")
def base(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("goldoracle") / "lake"
    s = _cfg(root)
    cfg = GoldJobConfig(s)
    _append(spark, s, fixture_df(spark, MESSAGES))
    _run_stream(spark, s)
    assert gd.run_gold(spark, cfg, None)["run_id"] == 1
    lease.acquire(s.lease_path, "rp-1")
    try:
        rp.run_replay(spark, s, rp.ReplayRequest("rp-1", 2, ("bad_enum",)))
    finally:
        lease.release(s.lease_path, "rp-1")
    assert gd.run_gold(spark, cfg, None)["cut_source"] == "replay rp-1"
    (root.parent / "run.json").write_text(json.dumps(FIXTURE["manifest"]), encoding="utf-8")
    return root


@pytest.fixture
def lake(base: Path, tmp_path: Path) -> Iterator[GoldJobConfig]:
    shutil.copytree(base, tmp_path / "lake")
    shutil.copy(base.parent / "run.json", tmp_path / "run.json")
    yield GoldJobConfig(_cfg(tmp_path / "lake"))


def _r13(spark: SparkSession, cfg: GoldJobConfig) -> tuple[str, set[str], dict[str, Any]]:
    s = cfg.silver
    g = gold_section(spark, s.table_path, s.late_path, s.control_path, s.replays_path,
                     cfg.gold_path)
    verdict, _ = evaluate_gold(g)
    return verdict, ogd.failing_parts(g["r13"]), g


def _other_versions(cfg: GoldJobConfig) -> dict[str, int | None]:
    return {t: dl.current_version(getattr(cfg.silver, t)) for t in OTHER}


def _runs(spark: SparkSession, cfg: GoldJobConfig) -> list[dict[str, Any]]:
    return [r.asDict() for r in spark.read.format("delta").load(cfg.runs_path).collect()]


def _rewrite_runs(spark: SparkSession, cfg: GoldJobConfig, rows: list[dict[str, Any]]) -> None:
    """A tamper: the append-only runs table rebuilt with these rows (copy only)."""
    from delta.tables import DeltaTable

    schema = gd.runs_schema()
    shutil.rmtree(cfg.runs_path)
    (DeltaTable.createIfNotExists(spark).location(cfg.runs_path).addColumns(schema)
     .property("delta.appendOnly", "true").execute())
    spark.createDataFrame([tuple(r[f.name] for f in schema.fields) for r in rows], schema) \
        .write.format("delta").mode("append").save(cfg.runs_path)


def _edit_run2(spark: SparkSession, cfg: GoldJobConfig, phases: tuple[str, ...],
               **change: Any) -> None:
    rows = _runs(spark, cfg)
    for r in rows:
        if r["run_id"] == 2 and r["phase"] in phases:
            r.update(change)
    _rewrite_runs(spark, cfg, rows)


def _overwrite_no_txn(spark: SparkSession, path: str, rows: list[Any]) -> int:
    df = spark.read.format("delta").load(path)
    spark.createDataFrame(rows, df.schema).coalesce(1).write.format("delta") \
        .mode("overwrite").save(path)
    v = dl.current_version(path)
    assert v is not None
    return v


def test_the_clean_lake_passes_r13_and_every_other_rule(spark: SparkSession,
                                                        lake: GoldJobConfig) -> None:
    verdict, parts, g = _r13(spark, lake)
    assert (verdict, parts) == ("PASS", set()), g["r13"]
    assert g["r13"]["run_id"] == 2 and g["r13"]["cut_source"] == "replay rp-1"
    assert g["behind_newest_cut"] == {"silver": 0, "late": 0, "dlq": 0, "resolutions": 0}
    failed, _, notes = check(spark, lake.silver, Path(lake.gold_path).parent.parent / "run.json")
    assert failed == set(), notes


@pytest.mark.parametrize(("tamper", "parts"), [
    ("T1", {"a"}), ("T2", {"c", "f"}), ("T3", {"d", "e", "f"}), ("T5", {"a"}),
    ("T6", {"e"}), ("T7", {"g"})])
def test_a_gold_tamper_fails_exactly_its_r13_parts(spark: SparkSession, lake: GoldJobConfig,
                                                   tamper: str, parts: set[str]) -> None:
    other = _other_versions(lake)
    runs = _runs(spark, lake)
    done2 = next(r for r in runs if (r["run_id"], r["phase"]) == (2, "completed"))
    if tamper == "T1":
        _rewrite_runs(spark, lake, [r for r in runs if r is not done2])
    elif tamper == "T2":
        rows = spark.read.format("delta").load(lake.match_results_path).collect()
        i = next(i for i, r in enumerate(rows) if r["winning_team"] is not None)
        d = rows[i].asDict()
        d["winning_team"] = "red" if d["winning_team"] == "blue" else "blue"
        rows[i] = tuple(d.values())
        v = _overwrite_no_txn(spark, lake.match_results_path, rows)
        _edit_run2(spark, lake, ("completed",), match_results_version=v)
    elif tamper == "T3":
        rows = spark.read.format("delta").load(lake.champion_patch_stats_path).collect()
        v = _overwrite_no_txn(spark, lake.champion_patch_stats_path, rows[1:])
        _edit_run2(spark, lake, ("completed",), champion_patch_stats_version=v)
    elif tamper == "T5":
        spark.createDataFrame([tuple(done2[f.name] for f in gd.runs_schema().fields)],
                              gd.runs_schema()).write.format("delta").mode("append") \
            .save(lake.runs_path)
    elif tamper == "T6":
        x = dict(done2["x_counts"])
        x["X2"] = x["X2"] + 1
        _edit_run2(spark, lake, ("completed",), x_counts=x)
    elif tamper == "T7":
        rows = spark.read.format("delta").load(lake.match_results_path).collect()
        _overwrite_no_txn(spark, lake.match_results_path, rows)
    verdict, got, g = _r13(spark, lake)
    assert verdict == "FAIL" and got == parts, g["r13"]
    assert _other_versions(lake) == other            # nothing R4-R12, R14 read has changed


def test_t4_an_unrecorded_cut_fails_b_only(spark: SparkSession, lake: GoldJobConfig) -> None:
    s = lake.silver
    before = dl.current_version(s.dlq_path)
    # A real later DLQ version that changes no row: a metadata-only commit. (An append of
    # an empty DataFrame writes no commit in Delta 4.4.1: found by this test's first run.)
    spark.sql(f"ALTER TABLE delta.`{s.dlq_path}` SET TBLPROPERTIES ('valkyrie.t4' = 'x')")
    after = dl.current_version(s.dlq_path)
    assert before is not None and after == before + 1
    assert spark.read.format("delta").option("versionAsOf", after).load(s.dlq_path) \
        .exceptAll(spark.read.format("delta").option("versionAsOf", before)
                   .load(s.dlq_path)).count() == 0
    done2 = next(r for r in _runs(spark, lake) if (r["run_id"], r["phase"]) == (2, "completed"))
    _edit_run2(spark, lake, ("started", "completed"), dlq_version=done2["dlq_version"] + 1)
    verdict, got, g = _r13(spark, lake)
    assert verdict == "FAIL" and got == {"b"}, g["r13"]
    failed, _, notes = check(spark, s, Path(lake.gold_path).parent.parent / "run.json")
    assert failed == set(), notes
