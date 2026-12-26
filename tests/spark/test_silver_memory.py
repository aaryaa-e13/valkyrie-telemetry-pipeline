"""What silver keeps from one batch to the next saves reads and changes nothing else (D10.7).

Runs inside the Spark image (make test-spark SPARK_TESTS=tests/spark/test_silver_memory.py)."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from streaming import dlq, silver  # noqa: E402
from streaming.config import SilverJobConfig  # noqa: E402
from tests.spark.dlq_helpers import (  # noqa: E402
    ATTEMPT_FIELDS,
    T0,
    Msg,
    _dlq,
    _load,
    _ready,
    bronze,
    ev,
)

TABLES = ("table_path", "late_path", "dlq_path", "resolutions_path", "control_path")
CLOCKS = {"ingest_time", "bronze_ingest_time", "silver_inserted_at", "dlq_inserted_at",
          "resolved_at", "processed_at"}


def at(seconds: int) -> datetime:
    return T0 + timedelta(seconds=seconds)


# One batch each: a row in every table, a dead letter that a valid copy repairs, quiet batches.
BATCHES: list[list[Msg]] = [
    [(0, ev("a", when=at(0)))],                                             # the snapshot
    [(1, ev("b", when=at(200))), (2, ev("f", when=at(200), region="XX"))],  # a dead letter
    [(3, ev("f", when=at(200)))],                                           # its valid copy
    [(4, ev("c", when=at(210)))],
    [(5, ev("late", when=at(-7200))), (6, ev("d", when=at(220)))],
    [(7, "{no json"), (8, ev("e", when=at(230)))],                          # without a key
    [(9, ev("g", when=at(240)))],
    [(10, ev("h", when=at(250), region="XX"))],                             # nothing accepted
    [(11, ev("i", when=at(400)))],
]


@pytest.fixture
def reads(monkeypatch: pytest.MonkeyPatch) -> dict[str, int]:
    """How often a batch read the control table and the open dead letters."""
    n = {"watermark": 0, "open": 0}

    def counted(name: str, real: Callable[..., Any]) -> Callable[..., Any]:
        def call(*args: Any) -> Any:
            n[name] += 1
            return real(*args)
        return call

    monkeypatch.setattr(silver, "prior_max_us", counted("watermark", silver.prior_max_us))
    monkeypatch.setattr(dlq, "open_keyed_ids", counted("open", dlq.open_keyed_ids))
    return n


def _content(spark: SparkSession, path: str) -> list[str]:
    drop = CLOCKS | ATTEMPT_FIELDS
    return sorted(str(sorted((k, str(v)) for k, v in r.items() if k not in drop))
                  for r in _load(spark, path))


def _run(spark: SparkSession, cfg: SilverJobConfig, batches: list[list[Msg]],
         memory: silver.Memory | None, reads: dict[str, int]) -> list[tuple[int, int]]:
    """(watermark reads, reads of the open dead letters) of every batch."""
    out = []
    for i, msgs in enumerate(batches):
        reads.update(watermark=0, open=0)
        silver.process_batch(bronze(spark, msgs), i, cfg, "q", memory)
        out.append((reads["watermark"], reads["open"]))
    return out


def test_the_same_tables_with_fewer_reads(spark: SparkSession, tmp_path: Path, tail_offsets: Any,
                                          reads: dict[str, int]) -> None:
    without = _ready(spark, tmp_path / "without", tail_offsets)
    with_it = _ready(spark, tmp_path / "with", tail_offsets)
    memory = silver.Memory()
    assert _run(spark, without, BATCHES, None, reads) == [
        (0, 1), (1, 1), (1, 1), (1, 1), (1, 1), (1, 1), (1, 1), (1, 0), (1, 1)]
    #  snapshot  first read; f waits   f repaired  read again   kept    a dead letter  kept
    assert _run(spark, with_it, BATCHES, memory, reads) == [
        (0, 1), (1, 1), (0, 0), (0, 1), (0, 0), (0, 1), (0, 0), (0, 0), (0, 1)]
    for table in TABLES:                       # the control rows hold the tables' versions too
        assert _content(spark, getattr(with_it, table)) == _content(spark,
                                                                    getattr(without, table)), table
    assert {r["event_id"] for r in _load(spark, with_it.late_path)} == {"late"}
    assert set(_dlq(spark, with_it)) >= {"id:f", "id:h"}
    assert [r["event_id"] for r in _load(spark, with_it.resolutions_path)] == ["f"]


def test_what_somebody_else_wrote_is_read_again(spark: SparkSession, tmp_path: Path,
                                                tail_offsets: Any, reads: dict[str, int]) -> None:
    """A replay that resolves f between two batches. A stale memory would call f open."""
    cfg = _ready(spark, tmp_path, tail_offsets)
    memory = silver.Memory()
    _run(spark, cfg, BATCHES[:2], memory, reads)
    schema = spark.read.format("delta").load(cfg.resolutions_path).schema
    row = dict.fromkeys(schema.names) | {
        "dlq_key": "id:f", "event_id": "f", "resolved_by": "replay", "resolved_to": "silver",
        "replay_id": "r-1", "rules_version_used": 2, "resolved_at": datetime.now(UTC)}
    spark.createDataFrame([row], schema).write.format("delta").mode("append").save(
        cfg.resolutions_path)
    spark.sql(f"ALTER TABLE delta.`{cfg.control_path}` SET TBLPROPERTIES ('who' = 'else')")
    reads.update(watermark=0, open=0)
    silver.process_batch(bronze(spark, BATCHES[2]), 2, cfg, "q", memory)
    assert reads == {"watermark": 1, "open": 1}
    assert [r["resolved_by"] for r in _load(spark, cfg.resolutions_path)] == ["replay"]


def test_a_batch_that_runs_again_or_follows_a_gap_trusts_nothing(
        spark: SparkSession, tmp_path: Path, tail_offsets: Any, reads: dict[str, int]) -> None:
    cfg = _ready(spark, tmp_path, tail_offsets)
    memory = silver.Memory()
    _run(spark, cfg, BATCHES[:2], memory, reads)
    for query, batch_id in (("q", 1), ("q", 3), ("another", 2)):
        reads.update(watermark=0, open=0)
        memory.prior_max_us(spark, cfg, query, batch_id)
        assert reads["watermark"] == 1, (query, batch_id)
    memory.prior_max_us(spark, cfg, "q", 2)
    assert reads["watermark"] == 1
