"""Phase 4 slice 5b (D3.1, D4.5): a valid copy resolves the open DLQ entry.

Runs inside the Spark image (make test-spark SPARK_TESTS=tests/spark/test_valid_copy.py).
Plan docs/plans/phase4-plan.md section 10. Every table and checkpoint lives in pytest's
tmp_path; every test asserts exact sets and counts.

    1. the three orders of a bad and a valid copy, in one lake (process_batch);
    2. a late valid copy resolves to late; a kill after each write of its batch, then
       the re-run: one resolution, written by whichever attempt reached the step;
    3. the step's ids are batch N's stream rows, never the plan's accepted ids: an open
       id accepted in an earlier batch, or held by a replay row, is left alone (WARNING);
    4. a replay after a valid_copy resolution does not select that entry (real stream);
    5. verify on v5 manifests (real stream): bad_first with a late valid copy, and
       valid_first: R14, R15 PASS, R8 balances.
"""

from __future__ import annotations

import logging
from dataclasses import fields
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from common.delta_log import current_version  # noqa: E402
from streaming import lease  # noqa: E402
from streaming import replay as rp  # noqa: E402
from streaming.config import SilverJobConfig  # noqa: E402
from streaming.silver import (  # noqa: E402
    plan_batch,
    process_batch,
    write_dlq,
    write_late,
    write_resolutions,
    write_silver,
)
from tests.gates_corpus import raw  # noqa: E402
from tests.spark.dlq_helpers import (  # noqa: E402
    T0,
    _cfg,
    _check_disjoint,
    _check_r8,
    _dlq,
    _ids,
    _load,
    _ready,
    bronze,
    ev,
    frozen,
)
from tests.spark.test_dlq_oracle import _append, _run_stream, _v1, check, kafka_df  # noqa: E402
from tests.spark.test_dlq_verify import _append_bronze, _run, _v5, _verify  # noqa: E402

RES = ("event_id", "resolved_by", "resolved_to", "replay_id", "resolved_query_id",
       "resolved_batch_id")


def _res(spark: SparkSession, cfg: SilverJobConfig) -> dict[str, tuple[Any, ...]]:
    rows = _load(spark, cfg.resolutions_path)
    out = {r["dlq_key"]: tuple(r[c] for c in RES) for r in rows}
    assert len(out) == len(rows), "a dlq_key resolved twice"
    return out


def _control(spark: SparkSession, cfg: SilverJobConfig, batch: int) -> list[dict[str, Any]]:
    return [r for r in _load(spark, cfg.control_path) if r["batch_id"] == batch]


# --- 1. the three orders ---------------------------------------------------------------------

def test_the_three_orders_of_a_bad_and_a_valid_copy(
        spark: SparkSession, tmp_path: Path, tail_offsets: Any) -> None:
    """v: valid first (batch 1), bad copy later (batch 2) -> rejected_dup_of_accepted.
    b: both in batch 1, bad first by offset -> the valid copy is kept (dup_in_batch).
    f: bad first (batch 1, DLQ), valid later (batch 2) -> inserted, entry resolved."""
    cfg = _ready(spark, tmp_path, tail_offsets)
    r1 = process_batch(bronze(spark, [(1, ev("v")), (2, ev("b", region="XX")), (3, ev("b")),
                                      (4, ev("f", region="XX"))]), 1, cfg, "q")
    _check_r8(r1)
    assert (r1["ontime_rows"], r1["dup_in_batch"], r1["rejected_rows"],
            r1["dlq_keyed_inserted_this_attempt"]) == (2, 1, 1, 1)
    assert set(_dlq(spark, cfg)) == {"id:f"} and _res(spark, cfg) == {}
    v_res = current_version(cfg.resolutions_path)
    r2 = process_batch(bronze(spark, [(5, ev("v", region="XX")), (6, ev("f"))]), 2, cfg, "q")
    _check_r8(r2)
    assert (r2["rejected_rows"], r2["rejected_dup_of_accepted"],
            r2["dlq_keyed_inserted_this_attempt"], r2["ontime_rows"],
            r2["inserted_this_attempt"], r2["dup_of_dlq"], r2["late_dup_of_dlq"]) \
        == (1, 1, 0, 1, 1, 0, 0)
    assert _ids(spark, cfg.table_path) == {"v", "b", "f"} and _ids(spark, cfg.late_path) == set()
    assert set(_dlq(spark, cfg)) == {"id:f"}
    assert _res(spark, cfg) == {"id:f": ("f", "valid_copy", "silver", None, "q", 2)}
    assert current_version(cfg.resolutions_path) == v_res + 1 == r2["resolutions_version"]
    _check_disjoint(spark, cfg)


# --- 2. a late valid copy; a kill after each write, then the re-run -------------------------

B1 = [(1, ev("anchor")), (2, ev("L", when=T0 - timedelta(hours=2), region="XX"))]
B2 = [(3, ev("L", when=T0 - timedelta(hours=2))), (4, ev("n", when=T0 + timedelta(seconds=2)))]
STEPS = ("dlq write", "late write", "silver write", "resolutions write")


@pytest.mark.parametrize("crash_after", [None, *STEPS])
def test_a_late_valid_copy_resolves_to_late_once_whatever_attempt_writes_it(
        spark: SparkSession, tmp_path: Path, tail_offsets: Any, crash_after: str | None) -> None:
    cfg = _ready(spark, tmp_path / "lake", tail_offsets)
    fz = tmp_path / "frozen"
    process_batch(frozen(spark, B1, fz / "b1"), 1, cfg, "q")
    assert set(_dlq(spark, cfg)) == {"id:L"}
    if crash_after is not None:
        steps = STEPS[:STEPS.index(crash_after) + 1]
        plan = plan_batch(frozen(spark, B2, fz / "b2"), 2, cfg, "q", datetime.now(UTC))
        try:
            write_dlq(spark, cfg, plan)
            if "late write" in steps:
                write_late(spark, cfg, plan)
            if "silver write" in steps:
                write_silver(spark, cfg, plan)
            if "resolutions write" in steps:
                got = write_resolutions(spark, cfg, plan)
                assert (got.open_accepted, got.found, got.to_late, got.inserted) == (1, 1, 1, 1)
        finally:
            plan.release()
    v_down = current_version(cfg.resolutions_path)
    row = process_batch(frozen(spark, B2, fz / "b2"), 2, cfg, "q")      # the (re-)run
    _check_r8(row)
    assert len(_control(spark, cfg, 2)) == 1
    assert (row["late_rows"], row["ontime_rows"], row["late_dup_of_dlq"]) == (1, 1, 0)
    assert _ids(spark, cfg.late_path) == {"L"} and _ids(spark, cfg.table_path) == {"anchor",
                                                                                   "n"}
    assert _res(spark, cfg) == {"id:L": ("L", "valid_copy", "late", None, "q", 2)}
    wrote = current_version(cfg.resolutions_path) - v_down
    assert wrote == (0 if crash_after == "resolutions write" else 1)
    assert row["resolutions_version"] == current_version(cfg.resolutions_path)
    # The re-run after "late write" / "silver write" inserted no late row itself, yet
    # wrote the resolution: its ids come from batch 2's rows in the tables.
    if crash_after in ("late write", "silver write"):
        assert row["late_inserted_this_attempt"] == 0
    _check_disjoint(spark, cfg)


# --- 3. the ids come from batch N's stream rows, not from the plan --------------------------

def test_open_ids_without_a_stream_row_of_this_batch_are_left_alone(
        spark: SparkSession, tmp_path: Path, tail_offsets: Any,
        caplog: pytest.LogCaptureFixture) -> None:
    """Two crafted states the stream never makes: `a` accepted in batch 1 and then given a
    DLQ entry; `r` held by a replay row that carries batch 3's (query, batch). Batch 3
    brings valid copies of both and of `f` (bad first, batch 1). Only f is resolved: a
    and r are among the plan's accepted ids and open, but have no stream row of batch 3
    (WARNING, R9's finding to report)."""
    cfg = _ready(spark, tmp_path, tail_offsets)
    process_batch(bronze(spark, [(1, ev("a")), (2, ev("f", region="XX")), (3, ev("z"))]),
                  1, cfg, "q")
    d = spark.read.format("delta").load(cfg.dlq_path)
    s = spark.read.format("delta").load(cfg.table_path)
    entry = d.where("dlq_key = 'id:f'").first().asDict()
    fakes = [{**entry, "dlq_key": f"id:{e}", "event_id": e} for e in ("a", "r")]
    spark.createDataFrame(fakes, d.schema).write.format("delta").mode("append").save(
        cfg.dlq_path)
    z = s.where("event_id = 'z'").first().asDict()
    (spark.createDataFrame([{**z, "event_id": "r", "origin": "replay", "replay_id": "rp-x",
                             "silver_query_id": "q", "silver_batch_id": 3}], s.schema)
     .write.format("delta").mode("append").save(cfg.table_path))
    with caplog.at_level(logging.WARNING, logger="streaming.silver"):
        row = process_batch(bronze(spark, [(4, ev("a")), (5, ev("r")), (6, ev("f"))]), 3,
                            cfg, "q")
    _check_r8(row)
    assert _res(spark, cfg) == {"id:f": ("f", "valid_copy", "silver", None, "q", 3)}
    warn = [r for r in caplog.records if "without a row of this batch" in r.getMessage()]
    assert len(warn) == 1
    assert (warn[0].fields["open_accepted"], warn[0].fields["found"]) == (3, 1)  # type: ignore[attr-defined]


# --- 4. a replay after a valid_copy resolution ------------------------------------------------

NOW = datetime.now(UTC).replace(microsecond=0)
T1 = NOW - timedelta(hours=1)


def _m(off: int, d: dict[str, Any], when: datetime) -> tuple[int, bytes, datetime, bytes]:
    return off, raw(d), when + timedelta(seconds=1), b"m-1"


def test_a_replay_does_not_select_an_entry_a_valid_copy_resolved(
        spark: SparkSession, tmp_path: Path) -> None:
    cfg = _cfg(tmp_path / "lake")
    t0, t1 = T1 + timedelta(minutes=10), T1 + timedelta(minutes=30)
    _append(spark, cfg, kafka_df(spark, [_m(0, ev("g", when=t0), t0)]))
    _run_stream(spark, cfg)                                         # batch 0: snapshot
    _append(spark, cfg, kafka_df(spark, [_m(1, ev("s1", when=t1, region="SEA"), t1),
                                         _m(2, ev("s2", when=t1, region="SEA"), t1)]))
    _run_stream(spark, cfg)                                         # both -> DLQ (bad_enum)
    _append(spark, cfg, kafka_df(spark, [_m(3, ev("s1", when=t1), t1)]))
    _run_stream(spark, cfg)                                         # s1's valid copy
    q = _load(spark, cfg.control_path)[0]["silver_query_id"]
    assert _res(spark, cfg) == {"id:s1": ("s1", "valid_copy", "silver", None, q, 2)}
    lease.acquire(cfg.lease_path, "rp-1")
    try:
        rp.run_replay(spark, cfg, rp.ReplayRequest("rp-1", 2, ("bad_enum",)))
    finally:
        if lease.read(cfg.lease_path) is not None:
            lease.force_release(cfg.lease_path)
    res = _res(spark, cfg)
    assert set(res) == {"id:s1", "id:s2"}
    assert res["id:s1"] == ("s1", "valid_copy", "silver", None, q, 2)          # untouched
    assert (res["id:s2"][1], res["id:s2"][3]) == ("replay", "rp-1")
    rows = [(r["event_id"], r["origin"]) for p in (cfg.table_path, cfg.late_path)
            for r in _load(spark, p) if r["event_id"] in ("s1", "s2")]
    assert sorted(rows, key=str) == sorted([("s1", None), ("s2", "replay")], key=str)
    rules, rep, notes = check(spark, cfg, _v1(tmp_path, ["g"]))
    assert rules == set(), notes
    dl = rep["dlq"]
    assert (dl["verdicts"]["R12"], dl["r15"]["lake_valid_copy_resolutions"],
            dl["r15"]["violations"]) == ("PASS", 1, 0)


# --- 5. verify on v5 manifests, the real stream ------------------------------------------------

def test_verify_v5_bad_first_with_a_late_valid_copy(spark: SparkSession,
                                                     tmp_path: Path) -> None:
    cfg = _cfg(tmp_path)
    _append_bronze(spark, cfg, [(1, ev("a", when=T0 - timedelta(hours=2), gold=-5)),
                                (2, ev("n"))])
    _run(spark, cfg)                                    # batch 0: the bad copy -> DLQ
    _append_bronze(spark, cfg, [(3, ev("a", when=T0 - timedelta(hours=2)))])
    _run(spark, cfg)                                    # batch 1: wm = T0 - 60 s -> late
    assert _ids(spark, cfg.late_path) == {"a"}
    rules, rep, notes = _verify(spark, cfg, tmp_path, [],
                                _v5(["a", "n"], 1, 3, [("a", 1)], "bad_first"))
    assert rules == set(), notes
    dl = rep["dlq"]
    assert {k: dl["verdicts"][k] for k in ("R8", "R9", "R14", "R15")} == dict.fromkeys(
        ("R8", "R9", "R14", "R15"), "PASS")
    assert (dl["r15"]["bad_first"], dl["r15"]["resolved"]) == (1, {"silver": 0, "late": 1})


def test_verify_v5_valid_first(spark: SparkSession, tmp_path: Path) -> None:
    cfg = _cfg(tmp_path)
    _append_bronze(spark, cfg, [(1, ev("v")), (2, ev("n"))])
    _run(spark, cfg)
    _append_bronze(spark, cfg, [(3, ev("v", gold=-5))])
    _run(spark, cfg)
    ctl = _load(spark, cfg.control_path)
    assert sum(int(r["rejected_dup_of_accepted"]) for r in ctl) == 1
    assert _load(spark, cfg.dlq_path) == [] and _load(spark, cfg.resolutions_path) == []
    rules, rep, notes = _verify(spark, cfg, tmp_path, [],
                                _v5(["v", "n"], 1, 3, [("v", 3)], "valid_first"))
    assert rules == set(), notes
    dl = rep["dlq"]
    assert {k: dl["verdicts"][k] for k in ("R8", "R10c", "R14", "R15")} == dict.fromkeys(
        ("R8", "R10c", "R14", "R15"), "PASS")
    assert (dl["r15"]["valid_first"], dl["r15"]["bad_first"]) == (1, 0)


def test_the_config_has_no_switch_for_the_step() -> None:
    """The resolution step always runs (D4.5): no config field turns it off."""
    names = {f.name for f in fields(SilverJobConfig)}
    assert not any("resol" in n and n != "resolutions_path" for n in names), names
