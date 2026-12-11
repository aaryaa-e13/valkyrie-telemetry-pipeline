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
