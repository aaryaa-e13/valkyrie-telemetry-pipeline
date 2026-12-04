"""Phase 3 slice 4, step 1: pin what the gold plan relies on (slice 4 plan section 8).

Like test_slice3_pins.py: each test pins one Delta answer before gold code depends on it.
If a pin contradicts the plan, slice 4 STOPs.

    G1  an overwrite with txnAppId/txnVersion writes a `txn` action into its own commit,
        which common.delta_log.txn_actions finds (gold step 7 and R13f look up "the
        version run n wrote" this way). A second overwrite with the same txn writes no
        commit (D3.2 P4, restated on a gold-shaped table).
    G2  an overwrite of a `coalesce(1)` DataFrame writes exactly one data file and leaves
        no file on disk that the log does not reference (D3.2 P7 found orphans from
        appends split over two partitions).

The third step 1 pin (a read-write bind mount inside a read-only one) is a docker probe,
not a Spark test: docs/plans/s4/mount-pin.txt.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from common import delta_log as dl  # noqa: E402

SCHEMA = "match_id string, n long"


def _overwrite(spark: SparkSession, p: str, rows: list[tuple[str, int]], txn: int | None,
               partitions: int = 1) -> None:
    df = spark.createDataFrame(rows, SCHEMA).repartition(max(partitions, 1))
    w = df.coalesce(1).write.format("delta").mode("overwrite")
    if txn is not None:
        w = w.option("txnAppId", "gold").option("txnVersion", txn)
    w.save(p)


def _data_files_on_disk(p: str) -> set[str]:
    root = Path(p)
    return {str(f.relative_to(root)) for f in root.rglob("*.parquet")
            if "_delta_log" not in f.parts}


def test_g1_an_overwrite_with_txn_records_its_txn_in_its_own_commit(
        spark: SparkSession, tmp_path: Path) -> None:
    p = str(tmp_path / "gold_t")
    _overwrite(spark, p, [("m-1", 1)], txn=1)
    _overwrite(spark, p, [("m-1", 1), ("m-2", 2)], txn=2)
    commits = dl.read_commits(Path(p))
    txns = dl.txn_actions(commits)
    assert [(t["delta_version"], t["appId"], t["version"]) for t in txns] == [
        (0, "gold", 1), (1, "gold", 2)]
    assert dl.current_version(p) == 1
    # P4 restated: the same txn again writes no commit and keeps the rows.
    _overwrite(spark, p, [("other", 9)], txn=2)
    assert dl.current_version(p) == 1
    assert sorted(tuple(r) for r in spark.read.format("delta").load(p).collect()) == [
        ("m-1", 1), ("m-2", 2)]
    # An overwrite without txn options: a commit without a txn action.
    _overwrite(spark, p, [("m-3", 3)], txn=None)
    assert dl.current_version(p) == 2
    assert [t["delta_version"] for t in dl.txn_actions(dl.read_commits(Path(p)))] == [0, 1]


@pytest.mark.parametrize("partitions", [1, 4])
def test_g2_a_coalesced_overwrite_writes_one_file_and_no_orphan(
        spark: SparkSession, tmp_path: Path, partitions: int) -> None:
    p = str(tmp_path / f"gold_c{partitions}")
    rows = [(f"m-{i}", i) for i in range(50)]
    for txn in (1, 2, 3):
        _overwrite(spark, p, rows[: 10 * txn], txn=txn, partitions=partitions)
        commits = dl.read_commits(Path(p))
        live = dl.live_adds(commits)
        assert len(live) == 1, live
        assert sum(int(json.loads(a["stats"])["numRecords"]) for a in live) \
            == 10 * txn
        referenced = {a["path"] for v, acts in commits for a in
                      (x.get("add") or x.get("remove") or {} for x in acts) if a}
        assert _data_files_on_disk(p) <= referenced, (_data_files_on_disk(p) - referenced)
