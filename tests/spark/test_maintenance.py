"""Phase 3 slice 6a: the control row's one file, OPTIMIZE / VACUUM, recorded-cut reads.

Runs inside the Spark image (make test-spark SPARK_TESTS=tests/spark/test_maintenance.py).
Every table lives in pytest's tmp_path. Plan: docs/plans/phase3-slice6-plan.md
sections 3-6 and 9 (D3.11).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from urllib.parse import unquote

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import DataFrame, SparkSession  # noqa: E402

from common import delta_log as dl  # noqa: E402
from streaming import silver  # noqa: E402
from streaming.silver import process_batch, write_control_row  # noqa: E402
from tests.spark.dlq_helpers import _ready  # noqa: E402
from tests.spark.test_late_routing import T0, _batch, r  # noqa: E402


def _data_files(table: str) -> set[str]:
    root = Path(table)
    return {str(f.relative_to(root)) for f in root.rglob("*.parquet")
            if "_delta_log" not in f.parts}


def _referenced(table: str) -> set[str]:
    return {unquote(a["add"]["path"]) for _, acts in dl.read_commits(Path(table))
            for a in acts if "add" in a}


def _two_partitions(real: Any) -> Any:
    """control_row_df as on the job's local[2]: the one row plus an empty partition."""
    def df(spark: SparkSession, row: dict[str, Any]) -> DataFrame:
        out = real(spark, row).repartition(2)
        assert out.rdd.getNumPartitions() == 2
        return out
    return df


# --- the control row: one append, one file (plan section 3) --------------------------------

def test_a_control_append_adds_exactly_one_file_even_from_two_partitions(
        spark: SparkSession, tmp_path: Path, tail_offsets: Any,
        monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = _ready(spark, tmp_path, tail_offsets)
    row = process_batch(_batch(spark, [r(1, "m", T0)]), 0, cfg, "q-1")   # writes control row 0
    before = _data_files(cfg.control_path)
    v0 = dl.current_version(cfg.control_path)
    monkeypatch.setattr(silver, "control_row_df", _two_partitions(silver.control_row_df))
    write_control_row(spark, cfg.control_path, {**row, "batch_id": 1})
    added = _data_files(cfg.control_path) - before
    adds = [a for a in dl.read_commit(cfg.control_path, v0 + 1) if "add" in a]
    assert (len(added), len(adds)) == (1, 1), (added, adds)
    assert added == {unquote(adds[0]["add"]["path"])}
    assert _data_files(cfg.control_path) <= _referenced(cfg.control_path)   # no orphan


def test_without_coalesce_the_same_append_leaves_one_orphan(spark: SparkSession,
                                                            tmp_path: Path) -> None:
    """The cause, pinned again on the real control schema (D3.2 P7): this is what the
    fix removes."""
    t = str(tmp_path / "control")
    row = {f.name: None for f in silver.CONTROL_SCHEMA.fields}
    row.update(silver_query_id="q-1", batch_id=0)
    _two_partitions(silver.control_row_df)(spark, row).write.format("delta").save(t)
    orphans = _data_files(t) - _referenced(t)
    assert len(orphans) == 1


# --- the job's table operations (plan sections 4-5) ------------------------------------------

def _small_table(spark: SparkSession, t: str, appends: int = 4) -> None:
    for i in range(appends):
        (spark.createDataFrame([(f"e{i}-{j}", i, {"k": j}) for j in range(3)],
                               "event_id string, n int, m map<string,int>")
         .repartition(1).write.format("delta").mode("append").save(t))


def test_optimize_keeps_every_row_and_every_old_version_reads(spark: SparkSession,
                                                               tmp_path: Path) -> None:
    from streaming import maintenance as m

    t = str(tmp_path / "t")
    _small_table(spark, t)
    rec = m.run_table(spark, "optimize", "silver", t, 168)
    assert m.table_failed("optimize", rec) is None, rec
    assert (rec["files_removed"], rec["files_added"], rec["rows"]) == (4, 1, 12)
    assert (rec["missing_after"], rec["extra_after"]) == (0, 0)
    chk = m.run_table(spark, "check-versions", "silver", t, 168)
    assert (chk["versions_checked"], chk["mismatch_count"]) == (5, 0), chk["mismatches"][:2]


def test_vacuum_dry_run_equals_the_independent_list(
        spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import os
    import shutil
    import time

    from e2e import faults_check as fc
    from streaming import maintenance as m

    t = str(tmp_path / "t")
    _small_table(spark, t, 2)
    old = Path(t) / "part-orphan-old.snappy.parquet"
    young = Path(t) / "part-orphan-young.snappy.parquet"
    scratch = tmp_path / "empty"              # an empty file, as Spark's empty partitions
    spark.createDataFrame([], "x int").coalesce(1).write.parquet(str(scratch))
    empty = next(scratch.glob("part-*.parquet"))
    for f in (old, young):
        shutil.copy(empty, f)
    week = time.time() - 8 * 86400
    os.utime(old, (week, week))
    monkeypatch.setattr(fc, "_parquet_rows", lambda f: spark.read.parquet(str(f)).count())
    rec = m.run_table(spark, "vacuum-dry", "control", t, 168)
    assert rec["files"] == [old.name], rec
    assert rec["version_after"] == rec["version_before"]                  # wrote nothing
    ind = fc.vacuum_candidates(Path(t), time.time(), 168)
    assert (ind["young_orphans"], [e["rows"] for e in ind["files"]]) == (1, [0])
    assert fc.compare_vacuum_lists(rec["files"], ind) == []
    assert old.exists() and young.exists()


def _file_added_at(table: str, version: int) -> str:
    """The one data file commit `version` added, read from that commit. Not by name order:
    the names carry a random UUID, so the first name sorted is any version's (WHAT_BROKE)."""
    files = [unquote(a["add"]["path"]) for v, acts in dl.read_commits(Path(table))
             if v == version for a in acts if "add" in a]
    assert len(files) == 1, files
    return files[0]


@pytest.mark.parametrize("deleted_from,unreadable", [(0, [0, 1, 2]), (1, [1, 2])],
                         ids=["version-0-file", "version-1-file"])
def test_check_versions_reads_files_and_reports_a_deleted_one(
        spark: SparkSession, tmp_path: Path, deleted_from: int, unreadable: list[int]) -> None:
    from streaming import maintenance as m

    t = str(tmp_path / "t")
    _small_table(spark, t, 3)                     # v0, v1, v2: one file each
    (Path(t) / _file_added_at(t, deleted_from)).unlink()   # listed by versions from it to v2
    chk = m.run_table(spark, "check-versions", "control", t, 168)
    assert [b["version"] for b in chk["mismatches"]] == unreadable, chk
    assert chk["mismatch_count"] == len(unreadable), chk
    assert all(isinstance(b["spark"], str) for b in chk["mismatches"]), chk
    assert m.table_failed("check-versions", chk)


def test_rule6_a_file_a_pinned_cut_reads_is_listed_by_vacuum_and_refused(
        spark: SparkSession, tmp_path: Path) -> None:
    """Rule #6 (D3.11, owner decision 1) on a real Delta table: once an OPTIMIZE's
    tombstones are older than 7 days, Delta's VACUUM lists the files it removed. The rule
    finds the ones a pinned version still lists, and the real VACUUM refuses. A pinned cut
    after the OPTIMIZE blocks nothing."""
    import json
    import os
    import shutil
    import time

    from e2e import maintenance_run as mr
    from streaming import maintenance as m

    built = str(tmp_path / "built")
    _small_table(spark, built, 3)                                   # v0, v1, v2
    old_files = [_file_added_at(built, v) for v in range(3)]
    rec = m.run_table(spark, "optimize", "silver", built, 168)      # v3 removes all three
    assert m.table_failed("optimize", rec) is None and rec["files_removed"] == 3, rec
    eight_days_ago = time.time() - 8 * 86400
    log3 = Path(built) / "_delta_log" / f"{3:020d}.json"
    acts = [json.loads(x) for x in log3.read_text().splitlines() if x.strip()]
    assert sum(1 for a in acts if "remove" in a) == 3
    for a in acts:
        if "remove" in a:                             # as if the OPTIMIZE ran 8 days ago
            a["remove"]["deletionTimestamp"] = int(eight_days_ago * 1000)
    log3.write_text("".join(json.dumps(a) + "\n" for a in acts))
    # Hadoop keeps a checksum of the old content next to the commit: a read would fail it
    (log3.parent / f".{log3.name}.crc").unlink(missing_ok=True)
    for f in old_files:
        os.utime(Path(built) / f, (eight_days_ago, eight_days_ago))
    paths = mr.Paths(tmp_path / "data")
    shutil.copytree(built, paths.table("silver"))  # a new path: no cached snapshot of v3
    dry = m.run_table(spark, "vacuum-dry", "silver", str(paths.table("silver")), 168)
    assert dry["files"] == sorted(old_files), dry                   # Delta lists all three
    approved = {"tables": {"silver": {"eligible": True, "paths": dry["files"]}}}
    with pytest.raises(mr.Refused, match="replay v1") as refused:
        mr.vacuum_rule6(paths, ["silver"], approved, {"silver": {"replay": 1, "control": 3}},
                        time.time())
    # v1 lists the files of v0 and v1; v2's file is listed by no pinned version
    assert old_files[0] in str(refused.value) and old_files[1] in str(refused.value)
    assert old_files[2] not in str(refused.value)
    report = mr.vacuum_rule6(paths, ["silver"], approved, {"silver": {"control": 3}},
                             time.time())
    assert report["silver"]["conflicts"] == {}, report


def test_the_real_vacuum_runs_deltas_dry_run_first_and_refuses_a_file_not_allowed(
        spark: SparkSession, tmp_path: Path) -> None:
    """The owner's hardening (2026-12-16) on a real Delta table: right before the VACUUMs the
    job runs Delta's DRY RUN of every table. A listed file outside the wrapper's checked list
    refuses (nothing deleted); with every listed file allowed, VACUUM deletes exactly them."""
    import os
    import shutil
    import time

    from streaming import maintenance as m

    lake = str(tmp_path / "lake")
    t = f"{lake}/{m.TABLES['control']}"
    _small_table(spark, t, 2)
    scratch = tmp_path / "empty"              # an empty file, as Spark's empty partitions
    spark.createDataFrame([], "x int").coalesce(1).write.parquet(str(scratch))
    empty = next(scratch.glob("part-*.parquet"))
    old = ["part-orphan-a.snappy.parquet", "part-orphan-b.snappy.parquet"]
    week = time.time() - 8 * 86400
    for name in old:
        shutil.copy(empty, Path(t) / name)
        os.utime(Path(t) / name, (week, week))
    until = time.time() + 3600
    with pytest.raises(m.Refused, match="control: part-orphan-b"):
        m.dry_run_before_vacuum(spark, ["control"], lake, 168, {"control": {old[0]}}, until)
    assert all((Path(t) / n).exists() for n in old)                     # nothing deleted
    listed = m.dry_run_before_vacuum(spark, ["control"], lake, 168, {"control": set(old)},
                                     until)
    assert listed == {"control": old}
    m.run_table(spark, "vacuum", "control", t, 168)
    assert not any((Path(t) / n).exists() for n in old)
    assert _data_files(t) == _referenced(t)                  # every file a version lists kept
    chk = m.run_table(spark, "check-versions", "control", t, 168)
    assert chk["mismatch_count"] == 0, chk


def test_recorded_cut_reads_refuse_a_session_that_skips_missing_files(
        spark: SparkSession) -> None:
    from streaming.spark_session import (
        IGNORE_MISSING_FILES,
        TIME_TRAVEL_RETENTION_CHECK,
        UnsafeSessionError,
        allow_recorded_cut_reads,
    )

    before = spark.conf.get(TIME_TRAVEL_RETENTION_CHECK, None)
    spark.conf.set(IGNORE_MISSING_FILES, "true")
    try:
        with pytest.raises(UnsafeSessionError, match="must be false"):
            allow_recorded_cut_reads(spark)
    finally:
        spark.conf.unset(IGNORE_MISSING_FILES)
    allow_recorded_cut_reads(spark)
    assert spark.conf.get(TIME_TRAVEL_RETENTION_CHECK) == "false"
    if before is None:
        spark.conf.unset(TIME_TRAVEL_RETENTION_CHECK)
    else:
        spark.conf.set(TIME_TRAVEL_RETENTION_CHECK, before)
