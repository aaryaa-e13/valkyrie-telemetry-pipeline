"""No silver batch is larger than its limit in bytes, however many files wait (D10.8).

Runs inside the Spark image (make test-spark SPARK_TESTS=tests/spark/test_silver_batch_limit.py).

A batch may now end inside a bronze version. The second test looks at that place: what is late
there, what the other tools say about it, and a kill."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from common.delta_log import current_version  # noqa: E402
from e2e.maintenance_run import consumed_bronze_version  # noqa: E402
from streaming import spark_session  # noqa: E402
from streaming.config import BronzeJobConfig, SilverJobConfig  # noqa: E402
from streaming.pipeline import SparkSteps  # noqa: E402
from tests.spark.test_late_routing import (  # noqa: E402
    ATTEMPT_FIELDS,
    T0,
    Row,
    W,
    _batch,
    _cfg,
    _check_disjoint_union,
    _commit,
    _control,
    _drop_newest_control_commit,
    _empty_bronze,
    _offset,
    _rows,
    _run,
    _uncommit,
    r,
)

HOUR = timedelta(hours=1)


def _files(cfg: SilverJobConfig, version: int) -> list[tuple[int, int]]:
    """(size, Kafka offset) of the files of one bronze commit, in the order Delta reads them."""
    log = Path(cfg.bronze_path) / "_delta_log" / f"{version:020d}.json"
    adds = [a["add"] for a in map(json.loads, log.read_text().splitlines()) if "add" in a]
    assert all(json.loads(a["stats"])["numRecords"] == 1 for a in adds)
    return [(a["size"], json.loads(a["stats"])["minValues"]["kafka_offset"]) for a in adds]


def _waiting(spark: SparkSession, cfg: SilverJobConfig) -> list[tuple[Row, int]]:
    """Silver has read one file. Then four bronze commits of four files with one row each. Every
    commit has a row that is two hours old. Returns (row, size of its file) in Delta's order."""
    _commit(spark, cfg, [r(0, "first", T0)])
    _run(spark, cfg)
    rows = {}
    for c in range(4):
        new = [r(10 * c + i + 1, f"e-{c}-{i}", T0 + c * HOUR + (-2 * HOUR if i == 3 else 0 * HOUR))
               for i in range(4)]
        rows.update({x[0]: x for x in new})
        _batch(spark, new).repartitionByRange(4, "kafka_offset").write.format("delta").mode(
            "append").save(cfg.bronze_path)
    newest = current_version(cfg.bronze_path)
    assert newest is not None
    out = [(rows[off], size) for v in range(newest - 3, newest + 1)
           for size, off in _files(cfg, v)]
    assert len(out) == 16
    return out


def test_no_batch_is_larger_than_the_limit(spark: SparkSession, tmp_path: Path) -> None:
    """Delta stops at the first file that reaches the limit: a batch without its last file is
    smaller than the limit. Without a limit all 16 files are one batch."""
    cfg = _cfg(tmp_path)
    _empty_bronze(spark, cfg)
    waiting = _waiting(spark, cfg)
    limit = int(2.5 * max(size for _, size in waiting))
    _run(spark, replace(cfg, max_bytes_per_trigger=limit))
    left, batches = list(waiting), []
    for row in _control(spark, cfg)[1:]:
        batches.append([left.pop(0) for _ in range(row["rows_in"])])
    assert left == [] and len(batches) > 3
    for b in batches:
        assert sum(size for _, size in b[:-1]) < limit, [size for _, size in b]
    for b in batches[:-1]:
        assert sum(size for _, size in b) >= limit              # and none is needlessly small
    _check_disjoint_union(spark, cfg, {"first", *(str(x[1]) for x, _ in waiting)})


def test_a_batch_that_ends_inside_a_bronze_version(spark: SparkSession, tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, max_files_per_trigger=3)                    # 3 of a version's 4 files
    _empty_bronze(spark, cfg)
    waiting = [x for x, _ in _waiting(spark, cfg)]
    _run(spark, cfg)
    control = _control(spark, cfg)
    assert [x["rows_in"] for x in control] == [1, 3, 3, 3, 3, 3, 1]
    ends = [_offset(cfg, n)["index"] for n in range(7)]
    assert [n for n, i in enumerate(ends) if i != -1] == [1, 2, 3, 5]

    # Late: judged against the batches before it, also if they hold files of the same version.
    late: set[str] = set()
    newest: datetime = T0
    for n in range(0, 16, 3):
        batch = waiting[n:n + 3]
        late |= {str(x[1]) for x in batch if x[2] <= newest - W}
        newest = max([newest, *(x[2] for x in batch)])
    assert set(_rows(spark, cfg.late_path)) == late and late
    sent = {"first", *(str(x[1]) for x in waiting)}
    _check_disjoint_union(spark, cfg, sent)

    # Until the version is read to its end, nobody may take it as read.
    whole = _state(cfg, 6)
    assert whole == (current_version(cfg.bronze_path), None)
    assert _state(cfg, 5) == (None, "batch 5 ended in the middle of a bronze version")

    # A kill in the batch that starts inside a version: the same rows, the same split.
    _uncommit(cfg, 6)
    _drop_newest_control_commit(spark, cfg)
    _run(spark, cfg)
    again = _control(spark, cfg)
    assert len(again) == 7 and set(_rows(spark, cfg.late_path)) == late
    same = set(control[6]) - ATTEMPT_FIELDS
    assert {k: again[6][k] for k in same} == {k: control[6][k] for k in same}
    _check_disjoint_union(spark, cfg, sent)


def _state(cfg: SilverJobConfig, batch: int) -> tuple[int | None, str | None]:
    """What `make optimize` and verify would say if the job had stopped after this batch."""
    cp = Path(cfg.checkpoint_path)
    seen = cp.parent / f"seen-{batch}"
    for part in ("offsets", "commits"):
        (seen / part).mkdir(parents=True, exist_ok=True)
        for n in range(batch + 1):
            (seen / part / str(n)).write_bytes((cp / part / str(n)).read_bytes())
    (seen / "metadata").write_bytes((cp / "metadata").read_bytes())
    return consumed_bronze_version(seen)


def test_the_job_broadcasts_only_small_tables(monkeypatch: pytest.MonkeyPatch) -> None:
    got: dict[str, Any] = {}

    class Stop(Exception):
        pass

    def build(*args: Any, **kw: Any) -> None:
        got.update(kw)
        raise Stop

    monkeypatch.setattr(spark_session, "build_spark", build)
    with pytest.raises(Stop):
        SparkSteps(BronzeJobConfig(), SilverJobConfig(), "local[1]", "1g").start_jvm()
    assert got["extra"] == {"spark.sql.autoBroadcastJoinThreshold": "1m"}
