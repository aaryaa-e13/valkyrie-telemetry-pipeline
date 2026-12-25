"""Phase 3 slice 1: verify R8, R9 and R10 on the real streaming query.

Runs inside the Spark image (make test-spark SPARK_TESTS=tests/spark/test_dlq_verify.py).
Every table and checkpoint lives in pytest's tmp_path. Every test asserts exact sets
and counts. Plan: docs/plans/phase3-plan.md sections 1-2, addenda A and B. Shared
builders: dlq_helpers.py.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from streaming.bronze import bronze_schema, ensure_bronze_table  # noqa: E402
from streaming.config import SilverJobConfig  # noqa: E402
from streaming.silver import (  # noqa: E402
    prepare_silver,
    start_silver_query,
)
from tests.spark.dlq_helpers import (  # noqa: E402
    KAFKA_SCHEMA,
    TOPIC,
    Msg,
    _cfg,
    _dlq,
    bronze,
    ev,
)

# --- 8. verify: R8, R9, good data rejected (the real streaming query) ---------------------

def _append_bronze(spark: SparkSession, cfg: SilverJobConfig, msgs: list[Msg]) -> None:
    ensure_bronze_table(spark, cfg.bronze_path,
                        bronze_schema(spark.createDataFrame([], KAFKA_SCHEMA)))
    bronze(spark, msgs).coalesce(1).write.format("delta").mode("append").save(cfg.bronze_path)


def _run(spark: SparkSession, cfg: SilverJobConfig) -> None:
    assert prepare_silver(spark, cfg) in {"fresh", "resume", "rebuild-from-bronze"}
    q = start_silver_query(spark, cfg, trigger={"availableNow": True})
    q.awaitTermination(300)
    assert q.exception() is None, q.exception()


def _verify(spark: SparkSession, cfg: SilverJobConfig, tmp_path: Path,
            ids: list[str], manifest: dict[str, Any] | None = None,
            ) -> tuple[set[str], dict[str, Any], list[str]]:
    """verify_silver on a v1 manifest of `ids` (or on `manifest` when given)."""
    from streaming.verify_manifest import evaluate_silver, verify_silver

    path = tmp_path / "run.json"
    path.write_text(json.dumps(manifest or {
        "manifest_version": 1, "run_id": "r1", "seed": 1, "topic": TOPIC,
        "totals": {"matches": 1, "events_generated": len(ids), "events_delivered": len(ids),
                   "events_failed": 0},
        "matches": {"m-1": {"events_generated": len(ids), "events_delivered": len(ids),
                            "max_match_seq": len(ids), "partitions": [0], "event_ids": ids}},
        "failed_event_ids": []}), encoding="utf-8")
    rep = verify_silver(spark, path, cfg.table_path, cfg.late_path, cfg.control_path,
                        cfg.checkpoint_path, cfg.bronze_path, 7)
    failed, notes = evaluate_silver(rep)
    rules = {m.group(1) for n in notes if (m := re.match(r"(?:\d+ )?(R\d+[a-i]?):", n))}
    assert failed == bool(rules), notes
    return rules, rep, notes


def test_verify_r8_r9_and_good_data_rejected(spark: SparkSession, tmp_path: Path) -> None:
    cfg = _cfg(tmp_path)
    _append_bronze(spark, cfg, [(1, ev("a")), (2, ev("b")), (3, ev("c", region="XX")),
                                (4, "{x")])
    _run(spark, cfg)
    rules, rep, notes = _verify(spark, cfg, tmp_path, ["a", "b"])
    assert rules == set(), notes
    dl, cons = rep["dlq"], rep["consistency"]
    # Manifest v1 has no kafka_offsets: R10b is not checkable (never a PASS).
    assert dl["verdicts"] == {"R8": "PASS", "R9": "PASS", "R10a": "PASS",
                              "R10b": "not checkable: the manifest has no kafka_offsets (v1)",
                              "R10c": "PASS", "R10d": "PASS", "R11": "PASS", "R12": "PASS",
                              "R14": "PASS",
                              "R15": "not checkable: the run has no bad copies (lake-wide: 0 "
                                     "valid_copy resolutions consistent)",
                              "R16": "not checkable: the manifest does not say how the messages "
                                     "lay in Kafka (before v8)"}

    assert (dl["phase3_batches"], dl["dlq_rows_for_run"], dl["dlq_total_rows"]) == (1, 0, 2)
    assert dl["versions_after_cut"] == {"silver": 0, "late": 0, "dlq": 0, "resolutions": 0}
    assert (cons["bronze_keyed_distinct_ids"], cons["silver_rows_upto_batch"],
            cons["dlq_open_keyed_rows_upto_batch"], cons["dlq_keyless_rows_upto_batch"],
            cons["control_keyless_rows_phase3"]) == (3, 2, 1, 1, 1)

    # Good data rejected: the manifest says c was a good event of the run.
    # c is then missing from silver/late (R2) AND sits in the DLQ (R10a): both are true.
    rules, rep, notes = _verify(spark, cfg, tmp_path, ["a", "b", "c"])
    assert rep["dlq"]["dlq_rows_for_run"] == 1
    assert rules == {"R2", "R10a"} and rep["dlq"]["r10"]["by_id_examples"] == ["id:c"], notes

    # R8 tamper: a control row whose equations do not add up (another query id, so
    # nothing else looks at it). Exactly R8 fails.
    row = spark.read.format("delta").load(cfg.control_path).first().asDict()
    row.update(silver_query_id="q-fake", rows_in=row["rows_in"] + 1)
    (spark.createDataFrame([row], spark.read.format("delta").load(cfg.control_path).schema)
     .write.format("delta").mode("append").save(cfg.control_path))
    rules, rep, notes = _verify(spark, cfg, tmp_path, ["a", "b"])
    assert rules == {"R8"}, notes
    assert rep["dlq"]["r8"]["examples"][0]["query_id"] == "q-fake"


def test_verify_r9_sees_a_dlq_row_for_an_accepted_id_inside_a_cut(
        spark: SparkSession, tmp_path: Path) -> None:
    cfg = _cfg(tmp_path)
    _append_bronze(spark, cfg, [(1, ev("a")), (2, ev("c", region="XX"))])
    _run(spark, cfg)
    # Tamper: a DLQ row for a (which is in silver), then one more batch, so the newest
    # cut includes the tampered DLQ version.
    d = spark.read.format("delta").load(cfg.dlq_path)
    fake = d.first().asDict()
    fake.update(dlq_key="id:a", event_id="a")
    spark.createDataFrame([fake], d.schema).write.format("delta").mode("append").save(
        cfg.dlq_path)
    rules, rep, notes = _verify(spark, cfg, tmp_path, ["a"])
    assert rep["dlq"]["versions_after_cut"]["dlq"] >= 1     # reported, not judged
    assert rep["dlq"]["r9"]["s_and_d_open"] == 0             # R9 reads at the cut
    _append_bronze(spark, cfg, [(3, ev("e"))])
    _run(spark, cfg)
    rules, rep, notes = _verify(spark, cfg, tmp_path, ["a", "e"])
    assert rep["dlq"]["r9"]["s_and_d_open"] == 1
    assert "R9" in rules and rep["dlq"]["verdicts"]["R9"] == "FAIL", notes


# --- Phase 4 slice 5a: bad copies in manifest v5 (plan section 9, D4.4) ------------------------
# A bad copy has the same event_id as a valid event and one keyed hard-rule fault: here
# gold = -5, so out_of_range, keyed id:<event_id> (simulator kind negative_gold).

BANDS = {"slight": {"min_x_watermark": 0.1, "max_x_watermark": 0.5, "min_delay_ms": 6000,
                    "max_delay_ms": 30000, "expected": "keep"},
         "very": {"min_x_watermark": 2.0, "max_x_watermark": 3.0, "min_delay_ms": 120000,
                  "max_delay_ms": 180000, "expected": "may_drop"}}


def _v5(ids: list[str], lo: int, hi: int, copies: list[tuple[str, int]],
        order: str) -> dict[str, Any]:
    """A v5 manifest: `ids` delivered at partition 0, offsets lo..hi (one message each,
    copies included), `copies` = (event_id, offset) of the bad copies."""
    n = hi - lo + 1
    return {
        "manifest_version": 5, "run_id": "r5", "seed": 1, "topic": TOPIC,
        "totals": {"matches": 1, "events_generated": len(ids), "events_delivered": len(ids),
                   "events_failed": 0, "messages_delivered": n},
        "matches": {"m-1": {"events_generated": len(ids), "events_delivered": len(ids),
                            "max_match_seq": len(ids), "partitions": [0], "event_ids": ids}},
        "failed_event_ids": [],
        "kafka_offsets": {"0": {"min": lo, "max": hi, "count": n}},
        "pacing": {"mode": "backfill", "time_scale": 1.0, "assumed_watermark_s": 60.0,
                   "late_fraction": 0.0, "late_too_late_share": 0.0, "bands": BANDS,
                   "measured": {"sent": n, "future_events": 0, "max_ahead_ms": 0,
                                "max_behind_ms": 0}},
        "late_counts": {"slight": 0, "very": 0}, "late_events_omitted_reason": None,
        "late_events": [], "bad_data": None, "duplicates": None, "shuffle": None,
        "bad_copies": {
            "bad_copy_fraction": 0.5, "order": order, "copies_planned": len(copies),
            "copies_delivered": len(copies), "by_reason": {"out_of_range": len(copies)},
            "copies_omitted_reason": None,
            "copies": [{"event_id": e, "match_id": "m-1", "event_type": "item_purchase",
                        "kind": "negative_gold", "field": "gold",
                        "expected_reason": "out_of_range", "order": order,
                        "expected_dlq_key": f"id:{e}" if order == "bad_first" else None,
                        "kafka_partition": 0, "kafka_offset": off} for e, off in copies]},
    }


def _dup_of_accepted(spark: SparkSession, cfg: SilverJobConfig) -> int:
    return sum(int(r.rejected_dup_of_accepted or 0) for r in
               spark.read.format("delta").load(cfg.control_path).collect())


def test_v5_valid_first_bad_copy_has_no_dlq_row_and_a_row_there_fails_r10c(
        spark: SparkSession, tmp_path: Path) -> None:
    cfg = _cfg(tmp_path)
    # z: a foreign bad message before the run (offset 0), so the DLQ has a row to copy.
    _append_bronze(spark, cfg, [(0, ev("z", region="XX")), (1, ev("a")), (2, ev("b"))])
    _run(spark, cfg)
    _append_bronze(spark, cfg, [(3, ev("a", gold=-5))])       # the bad copy, a batch later
    _run(spark, cfg)
    assert _dup_of_accepted(spark, cfg) == 1                   # counted, not dead-lettered
    manifest = _v5(["a", "b"], 1, 3, [("a", 3)], "valid_first")
    rules, rep, notes = _verify(spark, cfg, tmp_path, [], manifest)
    dl = rep["dlq"]
    assert rules == set(), notes
    assert {k: dl["verdicts"][k] for k in ("R8", "R9", "R10a", "R10b", "R10c", "R14")} == \
        dict.fromkeys(("R8", "R9", "R10a", "R10b", "R10c", "R14"), "PASS")
    assert dl["verdicts"]["R11"].startswith("not checkable: 1 ids have more than one bronze")
    assert dl["r10c"]["bad_copies"] == {"listed": 1, "expect_row": 0, "expect_none": 1,
                                        "found": 0, "unexpected": 0}
    # Tamper: a DLQ row id:a at the copy's offset (copied from z's row). A valid_first copy
    # must have none: R10c fails (R10a/R10b leave the key to R10c).
    d = spark.read.format("delta").load(cfg.dlq_path)
    fake = d.where("dlq_key = 'id:z'").first().asDict()
    fake.update(dlq_key="id:a", event_id="a", reason_code="out_of_range", kafka_offset=3)
    spark.createDataFrame([fake], d.schema).write.format("delta").mode("append").save(
        cfg.dlq_path)
    rules, rep, notes = _verify(spark, cfg, tmp_path, [], manifest)
    assert rules == {"R10c"}, notes
    assert rep["dlq"]["r10c"]["unexpected"] == 1
    assert rep["dlq"]["verdicts"]["R10a"] == rep["dlq"]["verdicts"]["R10b"] == "PASS"


def test_v5_bad_first_copy_in_an_earlier_batch_is_resolved_by_the_valid_one(
        spark: SparkSession, tmp_path: Path) -> None:
    """Phase 4 slice 5b (D3.1, D4.5): the valid copy of an id whose bad copy an earlier
    batch dead-lettered is accepted and resolves the entry. Every rule passes: R2 (it is
    in silver), R14 (nothing stranded), R15 (one valid_copy resolution from its batch),
    while R10a-c accept the bad copy's DLQ row as the manifest expects it. Before 5b it
    was stranded and R2 and R14 failed."""
    cfg = _cfg(tmp_path)
    _append_bronze(spark, cfg, [(1, ev("a", gold=-5))])
    _run(spark, cfg)
    _append_bronze(spark, cfg, [(2, ev("a")), (3, ev("b"))])
    _run(spark, cfg)
    assert set(_dlq(spark, cfg)) == {"id:a"}
    rules, rep, notes = _verify(spark, cfg, tmp_path, [],
                                _v5(["a", "b"], 1, 3, [("a", 1)], "bad_first"))
    dl = rep["dlq"]
    assert rules == set(), notes
    assert {k: dl["verdicts"][k] for k in ("R10a", "R10b", "R10c", "R14", "R15")} == \
        dict.fromkeys(("R10a", "R10b", "R10c", "R14", "R15"), "PASS")
    assert (dl["r15"]["bad_first"], dl["r15"]["resolved"], dl["r15"]["violations"],
            dl["r15"]["lake_valid_copy_resolutions"]) == (1, {"silver": 1, "late": 0}, 0, 1)
    assert dl["r10c"]["bad_copies"] == {"listed": 1, "expect_row": 1, "expect_none": 0,
                                        "found": 1, "unexpected": 0}
    # The same lake judged with the copy's reason wrong: R10c fails too.
    m = _v5(["a", "b"], 1, 3, [("a", 1)], "bad_first")
    m["bad_copies"]["copies"][0]["expected_reason"] = "bad_enum"
    m["bad_copies"]["by_reason"] = {"bad_enum": 1}
    rules, rep, notes = _verify(spark, cfg, tmp_path, [], m)
    assert rules == {"R10c"} and rep["dlq"]["r10c"]["wrong_reason"] == 1, notes
    # The same lake judged as if the copy had come second (valid_first): a resolution
    # that the manifest does not expect, and a DLQ row it does not expect: R10c and R15.
    m = _v5(["a", "b"], 1, 3, [("a", 1)], "valid_first")
    rules, rep, notes = _verify(spark, cfg, tmp_path, [], m)
    assert rules == {"R10c", "R15"}, notes
    assert "(valid_first): 1 resolutions, want none" in " ".join(rep["dlq"]["r15"]["examples"])
