"""Rules version 4 on real tables: a purchase without a price goes through the stream, and the dead
letters that version 3 made of such purchases are repaired by a replay (DR.3).

Every rule and every odd value is in tests/spark/test_avro.py; this is the way through the
tables."""

from __future__ import annotations

from datetime import UTC, timedelta
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from streaming import oracle_gates as og  # noqa: E402
from streaming import replay as rp  # noqa: E402
from tests.gates_corpus import DROP, ev  # noqa: E402
from tests.spark.dlq_helpers import _cfg, _load  # noqa: E402
from tests.spark.test_dlq_oracle import _append, _run_stream, kafka_df  # noqa: E402
from tests.spark.test_replay import T1, _by_id, _msg, _replay  # noqa: E402

FLAG = ["price_unknown"]


def test_from_dead_letters_to_silver_and_then_straight_there(spark: SparkSession,
                                                             tmp_path: Path) -> None:
    three = _cfg(tmp_path / "lake", rules_version=3)
    _append(spark, three, kafka_df(spark, [_msg(0, ev("g-1", when=T1), T1)]))
    _run_stream(spark, three)
    t = T1 + timedelta(minutes=5)
    _append(spark, three, kafka_df(spark, [
        _msg(1, ev("none", when=t, gold=DROP), t), _msg(2, ev("null", when=t, gold=None), t),
        _msg(3, ev("minus", when=t, gold=-1), t), _msg(4, ev("zero", when=t, gold=0), t),
        _msg(5, ev("no-item", when=t, gold=DROP, item_id=DROP), t)]))
    _run_stream(spark, three)
    dead = {r["event_id"]: r for r in _load(spark, three.dlq_path)}
    assert {k: r["reason_code"] for k, r in dead.items()} == {
        "none": "missing_required_field", "null": "missing_required_field",
        "minus": "out_of_range", "zero": "out_of_range", "no-item": "missing_required_field"}

    done = _replay(spark, three, rp.ReplayRequest(
        "rp-price", 4, ("missing_required_field", "out_of_range")))
    c = done["counts"]
    assert (done["status"], c["selected"], c["passed"], c["to_silver"], c["still_rejected"]) == (
        "completed", 5, 2, 2, 3)
    silver = _by_id(spark, three.table_path)
    assert set(silver) == {"g-1", "none", "null"}
    for name in ("none", "null"):
        row = silver[name]
        assert (row["gold"], row["quality_flags"], row["origin"]) == (None, FLAG, "replay")

    four = _cfg(tmp_path / "lake", rules_version=4)
    t += timedelta(minutes=5)
    _append(spark, four, kafka_df(spark, [
        _msg(6, ev("new", when=t, gold=DROP), t), _msg(7, ev("paid", when=t), t),
        _msg(8, ev("free", when=t, gold=0), t)]))
    _run_stream(spark, four)
    silver = _by_id(spark, four.table_path)
    assert set(silver) == {"g-1", "none", "null", "new", "paid"}
    assert (silver["new"]["gold"], silver["new"]["quality_flags"], silver["new"]["origin"]) == (
        None, FLAG, None)
    assert (silver["paid"]["gold"], silver["paid"]["quality_flags"]) == (100, [])
    last = max(_load(spark, four.control_path), key=lambda r: r["batch_id"])
    assert (last["rules_version"], last["flag_counts"], last["reject_counts"]) == (
        4, {"price_unknown": 1}, {"out_of_range": 1})
    for r in _load(spark, four.bronze_path):                    # verify's own rules agree
        v = og.classify(r["raw_value"], topic="t", partition=0, offset=0, rules_version=4,
                        ingest_time=r["ingest_time"].replace(tzinfo=UTC))
        assert (v.reason_code is None) == (r["event_id"] in silver), r["event_id"]
