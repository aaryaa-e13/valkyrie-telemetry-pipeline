"""Phase 3 slice 2: the three-way test (part 2), the watermark ignores bad rows (D3.7
condition 1), R10c/R10d/R11/R14 on a v4 lake built by the real stream, the 6 tamper
tests and R14's 3 tests.

Runs inside the Spark image (make test-spark SPARK_TESTS=tests/spark/test_dlq_oracle.py).
Every table and checkpoint lives in pytest's tmp_path. Tamper tests assert the EXACT set
of failing rules ("balance" = verify's consistency balance, which names no rule).
Plan: docs/plans/phase3-slice2-plan.md sections 4 and 6.
"""

from __future__ import annotations

import base64
import json
import re
import shutil
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common.manifest_reader import load_manifest  # noqa: E402
from simulator import corrupt  # noqa: E402
from streaming import oracle_gates as og  # noqa: E402
from streaming.bronze import bronze_schema, ensure_bronze_table, to_raw_rows  # noqa: E402
from streaming.config import SilverJobConfig  # noqa: E402
from streaming.silver import (  # noqa: E402
    REASON,
    REASONS,
    beyond_future_tolerance,
    key_ok,
    prepare_silver,
    process_batch,
    start_silver_query,
    with_gates,
)
from streaming.verify_manifest import evaluate_silver, verify, verify_silver  # noqa: E402
from tests.gates_corpus import corrupt_cases, corrupt_events, ev, raw  # noqa: E402
from tests.spark.dlq_helpers import KAFKA_SCHEMA, TOPIC, _cfg, _load, _ready, bronze  # noqa: E402

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
# One real bad-data run built on the host by tests/fixtures/build_bad_run.py (the Spark
# image cannot import the simulator's generator); drift-checked by a unit test.
FIXTURE = json.loads(Path("tests/fixtures/bad_run.json").read_text(encoding="utf-8"))
MESSAGES: list[dict[str, Any]] = FIXTURE["messages"]


def _t(text: str) -> datetime:
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=UTC)


def kafka_df(spark: SparkSession, msgs: list[tuple[int, bytes, datetime, bytes]]) -> DataFrame:
    """Bronze rows (to_raw_rows) for (offset, value, kafka_timestamp, key), partition 0."""
    return to_raw_rows(spark.createDataFrame(
        [(key, value, TOPIC, 0, off, kts) for off, value, kts, key in msgs], KAFKA_SCHEMA))


def fixture_df(spark: SparkSession, msgs: list[dict[str, Any]],
               pace: str = "backfill") -> DataFrame:
    """Bronze rows for fixture messages, with the ingest_time a real send gives them.

    backfill: the fixture's times (every send after the timeline's end, ingest 200 ms
    later). realtime: each message 0.5 s after its (logical) event_time, ingest 200 ms
    later."""
    rows, ingest = [], []
    for m in msgs:
        if pace == "backfill":
            kts, ing = _t(m["kafka_timestamp"]), _t(m["ingest_time"])
        else:
            kts = _t(m["event_time"]) + timedelta(milliseconds=500)
            ing = kts + timedelta(milliseconds=200)
        rows.append((m["key"].encode(), base64.b64decode(m["value_b64"]), TOPIC, 0,
                     m["offset"], kts))
        ingest.append((m["offset"], ing))
    raw = to_raw_rows(spark.createDataFrame(rows, KAFKA_SCHEMA))
    cols = raw.columns
    ing_df = spark.createDataFrame(ingest, "kafka_offset long, _ing timestamp")
    return (raw.join(ing_df, "kafka_offset").withColumn("ingest_time", F.col("_ing"))
            .withColumn("ingest_date", F.to_date("_ing")).select(*cols))


def _run_stream(spark: SparkSession, cfg: SilverJobConfig) -> None:
    assert prepare_silver(spark, cfg) in {"fresh", "resume", "rebuild-from-bronze"}
    q = start_silver_query(spark, cfg, trigger={"availableNow": True})
    q.awaitTermination(300)
    assert q.exception() is None, q.exception()


def _append(spark: SparkSession, cfg: SilverJobConfig, df: DataFrame) -> None:
    ensure_bronze_table(spark, cfg.bronze_path,
                        bronze_schema(spark.createDataFrame([], KAFKA_SCHEMA)))
    df.coalesce(1).write.format("delta").mode("append").save(cfg.bronze_path)


def check(spark: SparkSession, cfg: SilverJobConfig, manifest: Path,
          r12_scope: dict[str, Any] | None = None
          ) -> tuple[set[str], dict[str, Any], list[str]]:
    """(failing rules, report, notes); "balance" stands for the consistency balance,
    "not_in_bronze" for ids_not_in_bronze; R12's parts (R12a-i) count as R12.
    r12_scope: verify's R12 scope (None: every replay, as the library default)."""
    rep = verify_silver(spark, manifest, cfg.table_path, cfg.late_path, cfg.control_path,
                        cfg.checkpoint_path, cfg.bronze_path, 7, r12_scope=r12_scope)
    failed, notes = evaluate_silver(rep)
    rules = {m.group(1) for n in notes if (m := re.match(r"(?:\d+ )?(R\d+[a-i]?):", n))}
    rules = {"R12" if r.startswith("R12") else r for r in rules}
    if any("!= distinct keyed bronze ids" in n or "!= sum keyless_rows" in n for n in notes):
        rules.add("balance")
    if any("event_ids that bronze does not have" in n for n in notes):
        rules.add("not_in_bronze")
    assert failed == bool(rules), notes
    return rules, rep, notes


# --- 1. three-way test, part 2: the job's gates == corrupt.py == verify's gates ----------

def test_three_way_part2_the_jobs_gates_on_corrupted_bytes(spark: SparkSession) -> None:
    now = datetime.now(UTC).replace(microsecond=0)
    t = now - timedelta(minutes=1)
    cases = corrupt_cases(corrupt_events(t))
    start = t - timedelta(seconds=30)
    msgs, by_off = [], {}
    for i, (e, c) in enumerate(cases):
        value, _ = corrupt.corrupt_value(e, c, start)
        msgs.append((i, value, now, e.key))
        by_off[i] = (e, c, value)
    df = with_gates(kafka_df(spark, msgs), corrupt.RULES_VERSION_EXPECTED) \
        .withColumn("_keyed", key_ok()).withColumn("_beyond", beyond_future_tolerance())
    rows = df.select("kafka_offset", "_keyed", REASON, REASONS, "quality_flags", "_beyond",
                     F.unix_micros("ingest_time").alias("ing")).collect()
    assert len(rows) == len(cases) and {c.kind for _, c in cases} == set(corrupt.KINDS)
    for r in rows:
        e, c, value = by_off[r["kafka_offset"]]
        label = (e.event_type.value, c)
        x = corrupt.expected_for(c, e.event_type.value)
        job = (r["_keyed"], r[REASON], tuple(r[REASONS]), tuple(r["quality_flags"]))
        ov = og.classify(value.decode(), topic=TOPIC, partition=0, offset=r["kafka_offset"],
                         ingest_time=EPOCH + timedelta(microseconds=r["ing"]),
                         rules_version=corrupt.RULES_VERSION_EXPECTED)
        assert job == (ov.keyed, ov.reason_code, ov.reasons, ov.flags), (label, job, ov)
        # D3.7: the m_k exclusion is exactly the S1 condition (flag computed or not)
        assert r["_beyond"] == ("future_event_time" in r["quality_flags"]), label
        if x.cls == "dlq":
            assert (r[REASON], r["_keyed"]) == (x.code, x.key_kind == "id"), (label, job)
        else:
            assert (r[REASON], tuple(r["quality_flags"])) == (None, (x.code,)), (label, job)


# --- 2. D3.7 condition 1: bad rows must not move m_k or the watermark ---------------------

@pytest.mark.parametrize("pace", ["backfill", "realtime"])
def test_dlq_and_flagged_rows_do_not_change_m_k_or_the_watermark(
        spark: SparkSession, tmp_path: Path, tail_offsets: Any, pace: str) -> None:
    """The fixture run's good messages in 3 batches, twice: alone, and with the run's
    epoch_time (DLQ'd, keyed) and future_time (kept, flagged S1) messages at their own
    offsets. m_k and wm must be equal batch by batch (D3.7 condition 1)."""
    kinds = {"epoch_time", "future_time"}
    msgs = [m for m in MESSAGES if m["bad_kind"] is None or m["bad_kind"] in kinds]
    assert {m["bad_kind"] for m in msgs} == {None, *kinds}
    n = len(msgs)
    chunks = [msgs[k * n // 3:(k + 1) * n // 3] for k in range(3)]

    def run(name: str, with_bad: bool) -> tuple[list[dict[str, Any]], SilverJobConfig]:
        scfg = _ready(spark, tmp_path / name, tail_offsets)
        return [process_batch(fixture_df(spark, [m for m in c if with_bad or not m["bad_kind"]],
                                         pace), b, scfg, "q")
                for b, c in enumerate(chunks, start=1)], scfg   # batches 1-3: not snapshot

    (good, gcfg), (mixed, mcfg) = run("good", False), run("mixed", True)
    good_ids = {m["event_id"] for m in msgs if m["bad_kind"] is None}
    late_good = {r["event_id"] for r in _load(spark, gcfg.late_path)}
    late_mixed = {r["event_id"] for r in _load(spark, mcfg.late_path)}
    per_batch = [{"batch": g["batch_id"],
                  "bad": sorted(m["bad_kind"] for m in c if m["bad_kind"]),
                  "m_k good": g["batch_max_clamped_event_time"],
                  "m_k mixed": x["batch_max_clamped_event_time"],
                  "wm good": g["watermark_used"], "wm mixed": x["watermark_used"],
                  "late good": g["late_rows"], "late mixed": x["late_rows"]}
                 for g, x, c in zip(good, mixed, chunks, strict=True)]
    print(json.dumps(per_batch, default=str, indent=1))          # the evidence, either way
    assert sum(x["rejected_rows"] for x in mixed) == sum(
        1 for m in msgs if m["bad_kind"] == "epoch_time")
    assert [(x["batch_max_clamped_event_time"], x["watermark_used"]) for x in mixed] == [
        (g["batch_max_clamped_event_time"], g["watermark_used"]) for g in good], per_batch
    # The same good rows are routed to late (D3.7 decision); no bad row is late.
    assert late_good <= good_ids and late_mixed == late_good, (late_good, late_mixed)
    good_s = {r["event_id"] for r in _load(spark, gcfg.table_path)}
    mixed_s = {r["event_id"] for r in _load(spark, mcfg.table_path)}
    assert mixed_s & good_ids == good_s


@pytest.mark.parametrize(("ahead", "counts"), [
    (timedelta(minutes=5), True),                                   # == tolerance: counts
    (timedelta(minutes=5, milliseconds=1), False),                  # past it: never
], ids=["at-tolerance", "1ms-past"])
@pytest.mark.parametrize("cls", ["accepted", "flagged-other", "rejected"])
def test_a_row_past_the_s1_tolerance_never_feeds_m_k(
        spark: SparkSession, tmp_path: Path, tail_offsets: Any, ahead: timedelta,
        counts: bool, cls: str) -> None:
    """One good anchor row + one keyed row with event_time = ingest_time + ahead and a
    Kafka time after that: m_k is the anchor's unless the row is within the tolerance."""
    ing = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)
    anchor_t = ing - timedelta(minutes=1)
    t = ing + ahead
    change = {"flagged-other": {"victim_id": "p_000001"},           # + S2 self_kill
              "rejected": {"region": "XX"}}.get(cls, {})
    kind = "kill" if cls == "flagged-other" else "item_purchase"
    msgs = [{"offset": 1, "key": "m-1", "event_time": "", "kafka_timestamp": "",
             "ingest_time": "", "value_b64": base64.b64encode(
                 json.dumps(ev("anchor", when=anchor_t)).encode()).decode()},
            {"offset": 2, "key": "m-1", "value_b64": base64.b64encode(json.dumps(
                ev("x", when=t, kind=kind, **change)).encode()).decode()}]
    for m, et in zip(msgs, (anchor_t, t), strict=True):
        m["kafka_timestamp"] = (ing + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] \
            + "Z"
        m["ingest_time"] = ing.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
        m["event_time"] = et.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    scfg = _ready(spark, tmp_path, tail_offsets)
    row = process_batch(fixture_df(spark, msgs), 1, scfg, "q")
    assert row["rejected_rows"] == (1 if cls == "rejected" else 0)
    assert row["batch_max_clamped_event_time"] == (t if counts else anchor_t)


# --- 3. a v4 lake built by the real stream: every rule PASS ---------------------------------

@pytest.fixture(scope="module")
def v4base(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The fixture run (config.bad.yaml, a covering seed) through the real stream."""
    root = tmp_path_factory.mktemp("v4") / "lake"
    scfg = _cfg(root)
    _append(spark, scfg, fixture_df(spark, MESSAGES))
    _run_stream(spark, scfg)
    (root / "run.json").write_text(json.dumps(FIXTURE["manifest"]), encoding="utf-8")
    (root / "goods.json").write_text(json.dumps(
        {m["event_id"]: m["good"] for m in MESSAGES if m["good"]}), encoding="utf-8")
    return root


@pytest.fixture
def v4(v4base: Path, tmp_path: Path) -> Iterator[tuple[SilverJobConfig, Path]]:
    shutil.copytree(v4base, tmp_path / "lake")
    yield _cfg(tmp_path / "lake"), tmp_path / "lake" / "run.json"


def test_the_v4_lake_passes_every_rule_with_exact_evidence(
        spark: SparkSession, v4: tuple[SilverJobConfig, Path]) -> None:
    cfg, path = v4
    rules, rep, notes = check(spark, cfg, path)
    assert rules == set(), notes
    m = load_manifest(path)
    bd = m.bad_data
    assert bd is not None and bd.bad_events is not None
    dl = rep["dlq"]
    for r in ("R8", "R9", "R10a", "R10b", "R10c", "R10d", "R11", "R14"):
        assert dl["verdicts"][r] == "PASS", (r, dl["verdicts"][r])
    # Every hard gate, less the three that damaged JSON cannot meet (they are in test_avro.py).
    assert set(bd.expected_rejections) == set(og.HARD_CODES) - {
        "unknown_schema_id", "bad_avro", "not_storable"}
    # every soft gate of this rules version (price_unknown: version 4, test_avro.py)
    assert set(bd.expected_flags) == set(og.SOFT_CODES) - {"price_unknown"}
    assert dl["r10c"]["found_by_reason"] == bd.expected_rejections
    assert dl["r10c"]["extra_by_reason"] == {}
    assert dl["r10d"]["found_by_flag"] == bd.expected_flags | {"price_unknown": 0}
    assert set(dl["r10d"]["others_by_flag"].values()) == {0}
    assert (dl["r11"]["by_reason"], dl["r11"]["by_flag"]) == (bd.expected_rejections,
                                                              bd.expected_flags)
    ev_ = dl["bad_evidence"]
    assert not ev_["batches_shared"]
    assert ev_["control_reject_counts"] == bd.expected_rejections
    assert ev_["control_flag_counts"] == bd.expected_flags
    assert (ev_["dlq_expected_in_accepted"], ev_["flag_expected_in_dlq"]) == ({}, {})
    # R2 per C7: S ∪ L == C - expected DLQ ids
    assert rep["expected_unique_ids"] == len(m.event_ids) - bd.expected_dlq_count
    assert (rep["missing_ids"], rep["dlq_ids_in_accepted"]) == (0, 0)
    # R14 negative: every D_open id has only its bad copy
    r14 = dl["r14"]
    assert (r14["stranded_ids"], r14["counter_dup_of_dlq"]) == (0, 0)
    assert r14["copies_checked"] == r14["d_open_ids"] == bd.expected_by_key_kind["id"]
    # bronze R1 on v4: unreadable ids found by offset
    b = verify(spark, path, cfg.bronze_path)
    unreadable = sum(1 for x in bd.bad_events.values() if not x.id_readable)
    assert (b["missing_ids"], b["duplicate_rows"], b["expected_by_offset"],
            b["found_by_offset"]) == (0, 0, unreadable, unreadable) and unreadable > 0


def test_bronze_r1_misses_a_bad_message_that_is_not_at_its_offset(
        spark: SparkSession, v4: tuple[SilverJobConfig, Path]) -> None:
    cfg, path = v4
    data = json.loads(path.read_text())
    entry = next(e for e in data["bad_data"]["bad_events"] if e["kind"] == "malformed_json")
    entry["kafka_offset"] = 10_000
    path.write_text(json.dumps(data))
    b = verify(spark, path, cfg.bronze_path)
    assert b["missing_ids"] == 1 and b["missing_examples"] == [f"{TOPIC}/0/10000"]


# --- 4. the 6 tamper tests (plan section 4; sets derived, not run, before the run) --------

def _unlock(spark: SparkSession, path: str) -> None:
    spark.sql(f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES ('delta.appendOnly' = 'false')")


def _bad(path: Path, pred: Any) -> Any:
    bd = load_manifest(path).bad_data
    assert bd is not None and bd.bad_events is not None
    return next(b for b in bd.bad_events.values() if pred(b))


def _good_ids(path: Path) -> list[str]:
    m = load_manifest(path)
    assert m.bad_data is not None and m.bad_data.bad_events is not None
    return sorted(m.event_ids - set(m.bad_data.bad_events))


def _move_the_cut(spark: SparkSession, cfg: SilverJobConfig) -> None:
    """One more (foreign) good bronze row + a stream run: the newest cut then includes
    every table version written before it (R9 reads at the cut)."""
    t = datetime.now(UTC) - timedelta(seconds=5)
    msg = json.dumps(ev("foreign-1", when=t)).encode()
    _append(spark, cfg, kafka_df(spark, [(50_000, msg, t + timedelta(seconds=1), b"m-1")]))
    _run_stream(spark, cfg)


def test_tamper_delete_one_keyed_dlq_row(spark: SparkSession, v4: Any) -> None:
    cfg, path = v4
    b = _bad(path, lambda b: b.expected_key_kind == "id")
    _unlock(spark, cfg.dlq_path)
    spark.sql(f"DELETE FROM delta.`{cfg.dlq_path}` WHERE dlq_key = 'id:{b.event_id}'")
    rules, rep, notes = check(spark, cfg, path)
    assert rules == {"R10c", "R11", "balance"}, notes
    assert rep["dlq"]["r10c"]["missing"] == 1


def test_tamper_change_one_reason_code(spark: SparkSession, v4: Any) -> None:
    cfg, path = v4
    b = _bad(path, lambda b: b.expected_class == "dlq" and b.expected_code != "bad_patch_format")
    _unlock(spark, cfg.dlq_path)
    spark.sql(f"UPDATE delta.`{cfg.dlq_path}` SET reason_code = 'bad_patch_format' "
              f"WHERE dlq_key = '{b.dlq_key(TOPIC)}'")
    rules, rep, notes = check(spark, cfg, path)
    assert rules == {"R10c", "R11"}, notes
    assert rep["dlq"]["r10c"]["wrong_reason"] == 1


def test_tamper_a_dlq_row_for_a_good_event_in_silver(spark: SparkSession, v4: Any) -> None:
    cfg, path = v4
    gid = _good_ids(path)[0]
    s_row = spark.read.format("delta").load(cfg.table_path).where(f"event_id = '{gid}'").first()
    d = spark.read.format("delta").load(cfg.dlq_path)
    row = d.where("key_kind = 'event_id'").first().asDict()
    row.update(dlq_key=f"id:{gid}", event_id=gid, reason_code="bad_enum", reasons=["bad_enum"],
               kafka_partition=s_row["kafka_partition"], kafka_offset=s_row["kafka_offset"])
    spark.createDataFrame([row], d.schema).write.format("delta").mode("append").save(
        cfg.dlq_path)
    _move_the_cut(spark, cfg)
    rules, rep, notes = check(spark, cfg, path)
    assert rules == {"R10a", "R9", "R11", "balance"}, notes


def test_tamper_a_silver_row_for_a_dlq_id(spark: SparkSession, v4: Any) -> None:
    cfg, path = v4
    b = _bad(path, lambda b: b.kind == "bad_team")
    events = json.loads((path.parent / "goods.json").read_text())
    good = events[b.event_id]
    s = spark.read.format("delta").load(cfg.table_path)
    row = s.where("size(quality_flags) = 0").first().asDict()
    row.update({k: good.get(k) for k in ("event_id", "event_type", "match_id", "match_seq",
                                          "player_id", "champion_id", "team",
                                          "winning_team")})
    row.update(kafka_partition=b.kafka_partition, kafka_offset=b.kafka_offset)
    spark.createDataFrame([row], s.schema).write.format("delta").mode("append").save(
        cfg.table_path)
    _move_the_cut(spark, cfg)
    rules, rep, notes = check(spark, cfg, path)
    # R11 too: verify's gates reject this message, yet a row for it is in silver. (The plan
    # listed {R2, R9, balance}; R11 sees the same fault from the bronze side.)
    assert rules == {"R2", "R9", "R11", "balance"}, notes
    assert rep["dlq_ids_in_accepted"] == 1


def test_tamper_break_one_control_count(spark: SparkSession, v4: Any) -> None:
    cfg, path = v4
    c = spark.read.format("delta").load(cfg.control_path)
    row = c.first().asDict()
    row.update(silver_query_id="q-fake", rows_in=row["rows_in"] + 1)
    spark.createDataFrame([row], c.schema).write.format("delta").mode("append").save(
        cfg.control_path)
    rules, rep, notes = check(spark, cfg, path)
    assert rules == {"R8"}, notes


def test_tamper_drop_one_flag(spark: SparkSession, v4: Any) -> None:
    cfg, path = v4
    b = _bad(path, lambda b: b.expected_class == "flag")
    _unlock(spark, cfg.table_path)
    spark.sql(f"UPDATE delta.`{cfg.table_path}` SET quality_flags = CAST(array() AS ARRAY<STRING>) "
              f"WHERE event_id = '{b.event_id}'")
    rules, rep, notes = check(spark, cfg, path)
    assert rules == {"R10d", "R11"}, notes


# --- 5. R14: stranded valid copy (addendum A) ---------------------------------------------

def _v1(tmp_path: Path, ids: list[str]) -> Path:
    path = tmp_path / "v1.json"
    path.write_text(json.dumps({
        "manifest_version": 1, "run_id": "r1", "seed": 1, "topic": TOPIC,
        "totals": {"matches": 1, "events_generated": len(ids), "events_delivered": len(ids),
                   "events_failed": 0},
        "matches": {"m-1": {"events_generated": len(ids), "events_delivered": len(ids),
                            "max_match_seq": len(ids), "partitions": [0], "event_ids": ids}},
        "failed_event_ids": []}), encoding="utf-8")
    return path


def test_r14_real_path_a_valid_copy_after_a_dlq_copy(spark: SparkSession,
                                                     tmp_path: Path) -> None:
    """Batch 0: a bad copy of x (bad_team) -> DLQ. Batch 1: the valid copy of x.
    Phase 4 slice 5b (D3.1, D4.5): it is inserted and resolves x's entry, so nothing is
    stranded: R14 PASS, and R15's lake-wide part finds the one valid_copy resolution
    consistent. Before 5b it was counted (dup_of_dlq) and not inserted: R14 FAILed."""
    cfg = _cfg(tmp_path)
    t = datetime.now(UTC) - timedelta(seconds=30)
    _append(spark, cfg, bronze(spark, [(1, ev("x", when=t, kind="champion_pick", team="green")),
                                       (2, ev("anchor", when=t))]))
    _run_stream(spark, cfg)
    rules, rep, notes = check(spark, cfg, _v1(tmp_path, ["anchor"]))
    assert rules == set() and rep["dlq"]["verdicts"]["R14"] == "PASS", notes   # negative
    _append(spark, cfg, bronze(spark, [(3, ev("x", when=t, kind="champion_pick"))]))
    _run_stream(spark, cfg)
    ctl = _load(spark, cfg.control_path)
    assert sum(int(r["dup_of_dlq"]) + int(r["late_dup_of_dlq"]) for r in ctl) == 0
    assert [(r["dlq_key"], r["resolved_by"]) for r in _load(spark, cfg.resolutions_path)] == [
        ("id:x", "valid_copy")]
    rules, rep, notes = check(spark, cfg, _v1(tmp_path, ["anchor"]))
    assert rules == set(), notes
    dl = rep["dlq"]
    r14 = dl["r14"]
    assert (dl["verdicts"]["R14"], r14["stranded_ids"], r14["stranded_copies"],
            r14["counter_dup_of_dlq"], r14["d_open_ids"]) == ("PASS", 0, 0, 0, 0)
    assert (dl["r15"]["lake_valid_copy_resolutions"], dl["r15"]["violations"]) == (1, 0)
    assert dl["verdicts"]["R15"] == ("not checkable: the run has no bad copies (lake-wide: "
                                     "1 valid_copy resolutions consistent)")


def test_r14_tamper_a_stranded_valid_copy(spark: SparkSession, v4: Any) -> None:
    """On the clean v4 lake: the valid copy of a dead-lettered (keyed) id appended to
    bronze, then consumed by the stream. Phase 4 slice 5b: the job accepts it and
    resolves the entry, so R14 stays PASS. R15's run part FAILs, rightly: the manifest
    lists that id as a bad event of the run, not as a bad_first copy, so a valid_copy
    resolution for it is not what the run sent (its lake part finds the resolution
    consistent). The tamper then leaves the lake as a pre-5b job did (D3.1): the copy's
    row and its resolution deleted, and one more batch (a new event) so that the
    recorded cut holds the tamper. Exactly R14 fails (the job's counter says 0: the two
    signals disagree); R9 stays PASS."""
    cfg, path = v4
    b = _bad(path, lambda b: b.kind == "bad_patch")
    events = json.loads((path.parent / "goods.json").read_text())
    good = json.dumps(events[b.event_id]).encode()
    _append(spark, cfg, kafka_df(spark, [(60_000, good, datetime.now(UTC), b"m-x")]))
    _run_stream(spark, cfg)
    res = _load(spark, cfg.resolutions_path)
    assert [(r["dlq_key"], r["resolved_by"]) for r in res] == [(f"id:{b.event_id}",
                                                                "valid_copy")]
    rules, rep, notes = check(spark, cfg, path)
    dl = rep["dlq"]
    assert (dl["verdicts"]["R14"], dl["r14"]["stranded_ids"]) == ("PASS", 0), notes
    r15 = dl["r15"]
    assert (dl["verdicts"]["R15"], r15["lake_valid_copy_resolutions"], r15["run_violations"],
            r15["lake_violations"]) == ("FAIL", 1, 1, 0), notes
    assert "does not list as bad_first" in r15["examples"][0]
    # The tamper: what a pre-5b job left. The tables are append-only again before the
    # next batch (the job's start-up check refuses them otherwise).
    for p in (cfg.table_path, cfg.late_path, cfg.resolutions_path):
        _unlock(spark, p)
        spark.sql(f"DELETE FROM delta.`{p}` WHERE event_id = '{b.event_id}'")
        spark.sql(f"ALTER TABLE delta.`{p}` SET TBLPROPERTIES ('delta.appendOnly' = 'true')")
    now = datetime.now(UTC)
    _append(spark, cfg, kafka_df(spark, [(60_001, raw(ev("tick", when=now)),
                                          now, b"m-y")]))
    _run_stream(spark, cfg)
    rules, rep, notes = check(spark, cfg, path)
    assert rules == {"R14"}, notes
    dl = rep["dlq"]
    assert dl["verdicts"]["R9"] == "PASS"
    assert (dl["r14"]["stranded_ids"], dl["r14"]["examples"],
            dl["r14"]["counter_dup_of_dlq"]) == (1, [b.event_id], 0)
    assert "DISAGREE" in " ".join(notes)
    assert dl["verdicts"]["R11"].startswith("not checkable: 1 ids have more than one")
    assert dl["r15"]["lake_valid_copy_resolutions"] == 0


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
def v4rbase(spark: SparkSession, v4base: Path, tmp_path_factory: pytest.TempPathFactory
            ) -> Path:
    root = tmp_path_factory.mktemp("v4r") / "lake"
    shutil.copytree(v4base, root)
    assert _replay(spark, _cfg(root))["status"] == "completed"
    return root


@pytest.fixture
def v4r(v4rbase: Path, tmp_path: Path) -> Iterator[tuple[SilverJobConfig, Path]]:
    shutil.copytree(v4rbase, tmp_path / "lake")
    yield _cfg(tmp_path / "lake"), tmp_path / "lake" / "run.json"


def _sql(spark: SparkSession, path: str, stmt: str) -> None:
    _unlock(spark, path)
    spark.sql(stmt.format(t=f"delta.`{path}`"))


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


def test_t7_another_writer_commits_to_silver_between_the_cuts(spark: SparkSession,
                                                              v4: Any) -> None:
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
