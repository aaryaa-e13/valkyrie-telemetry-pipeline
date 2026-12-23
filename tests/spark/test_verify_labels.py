"""Phase 4 slice 2 (plan section 6, D4.2): R4/R5's labels gate on lakes the REAL silver job
built (process_batch), and C6: does condition (c) make isolation redundant?

R4/R5 trust the manifest's band labels, which hold only if no row could push the
watermark past a keep event. The gate judges R4/R5 only under (a) one silver batch,
(b) the run's own span under W, or (c) kept up: every keep row's batch started less than
W after its event time (and not before its Kafka time). Order: W check, labels, isolation.
Each R4/R5 case is judged twice: by the rule before C6 (isolation decides everywhere) and
by the C6 rule (`isolation_decides_under_c=False`). Verify uses C6 since Phase 4 slice 5a
(the owner's decision of 2026-12-20, D4.2), so both() also checks that the verdicts verify
stored are the C6 ones.

Lakes (pytest's tmp_path only; W = 60 s; T0 = 2026-11-19 12:00 UTC):

    kept_up  test_verify_oracle.py's story as a realtime run that kept up. The job's clock
             is scripted: each batch starts a few seconds after its newest Kafka time.
               batch 0 at T0+5   a0 T0-30 (Kafka T0-29), a1 T0 (T0+1)   -> silver; m_0 T0
               batch 1 at T0+15  b0 T0+10 (T0+11), s1 T0-20 slight (T0+12) -> silver,
                                 v1 T0-90 very (T0+12)                   -> late;  m_1 T0+10
               batch 2 at T0+25  c0 T0+20 (T0+21), v2 T0-40 very (T0+22) -> silver (wm T0-50)
               bronze only       f-old T0-1 day; an unparsable row with a far-future Kafka time
             (c) holds (max keep wait 35 s); not (a) (3 batches), not (b) (own span 110 s).
    pushed   kept_up's batches 0-2, but batch 1 also holds a foreign row f-push T0+80
             (Kafka T0+81) and starts at T0+85; batch 2 starts at T0+95. wm(2) = T0+20, so
             the job routes the keep row c0 (T0+20) late. C6 case 1.
    smoke4   the D3.11 "smoke 4" shape: a backfill run (processed now, weeks after its event
             times), match B alone in batch 0, match A in batch 1:
               long   A T0+20..T0+50, B T0+70..T0+100: wm(1) = T0+40, A's first 3 rows
                      are routed late although labelled on time; span 80 s >= W
               short  A T0..T0+20, B T0+30..T0+50: wm(1) = T0-10, nothing late; span 50 s
"""

from __future__ import annotations

import shutil
from collections.abc import Iterator
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from streaming import oracle as orc  # noqa: E402
from streaming import silver as silver_job  # noqa: E402
from streaming.bronze import bronze_schema, ensure_bronze_table  # noqa: E402
from streaming.config import SilverJobConfig  # noqa: E402
from streaming.silver import ensure_silver_tables, process_batch  # noqa: E402
from tests.spark.test_verify_oracle import (  # noqa: E402
    _NOW,
    FOREIGN,
    KAFKA_SCHEMA,
    MS,
    RUN_IDS,
    T0,
    TAIL,
    Row,
    S,
    _cfg,
    _df,
    _sql,
    check,
    manifest_v3,
    ts,
)

DAY = timedelta(days=1)
KEPT: list[list[Row]] = [
    [(0, "a0", T0 - 30 * S, T0 - 29 * S), (1, "a1", T0, T0 + S)],
    [(2, "b0", T0 + 10 * S, T0 + 11 * S), (3, "s1", T0 - 20 * S, T0 + 12 * S),
     (4, "v1", T0 - 90 * S, T0 + 12 * S)],
    [(5, "c0", T0 + 20 * S, T0 + 21 * S), (6, "v2", T0 - 40 * S, T0 + 22 * S)],
]
KEPT_STARTS = [T0 + 5 * S, T0 + 15 * S, T0 + 25 * S]
F_PUSH: Row = (9, "f-push", T0 + 80 * S, T0 + 81 * S)
PUSHED: list[list[Row]] = [KEPT[0], [*KEPT[1], F_PUSH], KEPT[2]]
PUSHED_STARTS = [T0 + 5 * S, T0 + 85 * S, T0 + 95 * S]


def _match(prefix: str, start: datetime, n: int) -> list[Row]:
    """n events 10 s apart from `start`; offsets filled in by `_numbered`."""
    return [(0, f"{prefix}{i}", start + 10 * i * S, "auto") for i in range(n)]


def _numbered(batches: list[list[Row]]) -> list[list[Row]]:
    off = 0
    out = []
    for b in batches:
        out.append([(off + i, e, t, k) for i, (_, e, t, k) in enumerate(b)])
        off += len(b)
    return out


SMOKE4_LONG = _numbered([_match("b", T0 + 70 * S, 4), _match("a", T0 + 20 * S, 4)])
SMOKE4_SHORT = _numbered([_match("b", T0 + 30 * S, 3), _match("a", T0, 3)])


class _Clock(datetime):
    """streaming.silver's `datetime` while a scripted lake is built: now() returns the
    next scripted batch start (process_batch reads it once, as `processed_at`)."""

    starts: list[datetime] = []

    @classmethod
    def now(cls, tz: Any = None) -> datetime:  # noqa: ARG003 (same signature as datetime)
        return cls.starts.pop(0)


def _build(spark: SparkSession, root: Path, batches: list[list[Row]],
           bronze_only: list[Row], starts: list[datetime] | None) -> Path:
    """Bronze with every row, then one process_batch per batch (query q-1). `starts`:
    the scripted processed_at of each batch; None keeps the real clock."""
    cfg = _cfg(root)
    ensure_bronze_table(spark, cfg.bronze_path,
                        bronze_schema(spark.createDataFrame([], KAFKA_SCHEMA)))
    ensure_silver_tables(spark, cfg)
    offsets = Path(cfg.checkpoint_path) / "offsets"
    offsets.mkdir(parents=True)
    for k in range(len(batches)):          # batches > 0 are not snapshot batches
        (offsets / str(k)).write_text(TAIL % (k + 1), encoding="utf-8")
    rows = [x for b in batches for x in b] + bronze_only
    _df(spark, rows).coalesce(1).write.format("delta").mode("append").save(cfg.bronze_path)
    with pytest.MonkeyPatch.context() as mp:
        if starts is not None:
            _Clock.starts = list(starts)
            mp.setattr(silver_job, "datetime", _Clock)
        for n, b in enumerate(batches):
            process_batch(_df(spark, b), n, cfg, "q-1")
        if starts is not None:
            assert _Clock.starts == [], "process_batch read the clock more than once"
    return root


@pytest.fixture(scope="module")
def kept_up_base(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Path:
    return _build(spark, tmp_path_factory.mktemp("kept") / "lake", KEPT, FOREIGN, KEPT_STARTS)


@pytest.fixture
def kept_up(kept_up_base: Path, tmp_path: Path) -> Iterator[SilverJobConfig]:
    shutil.copytree(kept_up_base, tmp_path / "lake")
    yield _cfg(tmp_path / "lake")


def both(rep: dict[str, Any]) -> tuple[str, str]:
    """(R5 under the rule before C6, R5 under C6); R4 must agree with R5 in each. Verify
    judges with C6 since slice 5a: its stored verdicts are the C6 ones."""
    v = orc.verdicts(rep["oracle"])
    c6 = orc.verdicts(rep["oracle"], isolation_decides_under_c=False)
    assert v["R4"] == v["R5"] and c6["R4"] == c6["R5"], (v, c6)
    assert rep["oracle"]["verdicts"] == c6, (rep["oracle"]["verdicts"], c6)
    return v["R5"], c6["R5"]


def labels(rep: dict[str, Any]) -> dict[str, Any]:
    return rep["oracle"]["labels"]


# --- (c) on the kept-up lake ------------------------------------------------------------------

def test_kept_up_lake_is_judged_under_c_and_passes(spark, tmp_path, kept_up) -> None:
    rules, rep, notes = check(spark, tmp_path, kept_up)
    o, lab = rep["oracle"], labels(rep)
    assert rules == set(), notes
    assert o["verdicts"] == dict.fromkeys(("R4", "R5", "R6a", "R6b", "R6c", "R6d"), "PASS")
    assert (lab["checkable"], lab["condition"], lab["conditions_met"]) == (True, "c", ["c"])
    assert lab["a"] == {"holds": False, "silver_batches": 3}
    assert (lab["b"]["holds"], lab["b"]["margin_ms"]) == (False, -50_000)
    assert {k: lab["c"][k] for k in ("holds", "keep_rows", "max_wait_ms", "max_wait_event",
                                     "clock_problems")} \
        == {"holds": True, "keep_rows": 5, "max_wait_ms": 35_000, "max_wait_event": "s1",
            "clock_problems": 0}
    assert o["isolation"]["checkable"] is True
    assert o["isolation"]["margin_ms"] == (DAY - 30 * S) // MS
    assert o["bands"] == {"ontime": {"expected": 4, "silver": 4, "late": 0},
                          "slight": {"expected": 1, "silver": 1, "late": 0},
                          "very": {"expected": 2, "silver": 1, "late": 1}}
    assert [(b["batch_id"], b["processed_at_us"]) for b in o["timing"]["run_batches"]] == [
        (k, int(t.timestamp()) * 1_000_000) for k, t in enumerate(KEPT_STARTS)]
    assert both(rep) == ("PASS", "PASS")


def test_r2_a_lost_keep_id_also_fails_r5_under_c(spark, tmp_path, kept_up) -> None:
    rules, rep, _ = check(spark, tmp_path, kept_up, manifest_v3(RUN_IDS + ["x9"]))
    assert rules == {"R2", "R5"} and labels(rep)["condition"] == "c"
    assert rep["oracle"]["r4_r5"]["r5_examples"] == [
        {"event_id": "x9", "band": "ontime", "delay_ms": 0}]


def test_r4_r5_catch_a_watermark_ahead_of_its_clamp_and_r6_does_not(
        spark, tmp_path, kept_up) -> None:
    # As if batch 1 had recorded an unclamped m_1 = T0+90 (a future event time counted):
    # wm(2) = T0+30, and batch 2 routed c0 (keep, T0+20) and v2 late by it. The job agrees
    # with its own control table, so R6a-d are quiet; c0's batch started 5 s after it, so
    # (c) holds and only R4/R5 can say the watermark ran ahead of time.
    _sql(spark, kept_up.control_path,
         f"UPDATE {{t}} SET batch_max_clamped_event_time = {ts(T0 + 90 * S)} "
         "WHERE batch_id = 1")
    _sql(spark, kept_up.control_path,
         f"UPDATE {{t}} SET watermark_used = {ts(T0 + 30 * S)} WHERE batch_id = 2")
    late_cols = spark.read.format("delta").load(kept_up.late_path).columns
    moved = (spark.read.format("delta").load(kept_up.table_path)
             .where("event_id IN ('c0', 'v2')")
             .withColumn("watermark_used", F.expr(ts(T0 + 30 * S)))
             .withColumn("lag_behind_wm_ms",
                         (F.unix_millis(F.expr(ts(T0 + 30 * S)))
                          - F.unix_millis("event_time")).cast("long"))
             .select(*late_cols))
    kept = spark.createDataFrame(moved.collect(), moved.schema)    # before the DELETE
    assert kept.count() == 2
    _sql(spark, kept_up.table_path, "DELETE FROM {t} WHERE event_id IN ('c0', 'v2')")
    kept.write.format("delta").mode("append").save(kept_up.late_path)
    rules, rep, notes = check(spark, tmp_path, kept_up)
    assert rules == {"R4", "R5"}, notes
    assert labels(rep)["condition"] == "c" and rep["oracle"]["isolation"]["checkable"]
    assert rep["oracle"]["r4_r5"]["r4_examples"] == [
        {"event_id": "c0", "band": "ontime", "delay_ms": 0}]
    assert both(rep) == ("FAIL", "FAIL")


# --- C6 -----------------------------------------------------------------------------------------

def test_c6_case1_a_foreign_row_that_moves_wm_past_a_keep_row_is_never_judged(
        spark, tmp_path_factory) -> None:
    root = _build(spark, tmp_path_factory.mktemp("pushed") / "lake", PUSHED, FOREIGN,
                  PUSHED_STARTS)
    cfg = _cfg(root)
    late_ids = {r.event_id for r in spark.read.format("delta").load(cfg.late_path)
                .select("event_id").collect()}
    assert late_ids == {"v1", "c0", "v2"}       # the job routed the keep row c0 late
    rules, rep, notes = check(spark, tmp_path_factory.mktemp("pushed-check"), cfg)
    lab = labels(rep)
    assert rules == set(), notes                 # nothing lost, nothing doubled
    assert lab["checkable"] is False and lab["c"]["holds"] is False
    assert lab["c"]["max_wait_ms"] >= 60_000     # the proof: the keep rows waited >= W
    assert rep["oracle"]["isolation"]["checkable"] is False      # f-push is foreign
    assert (rep["oracle"]["r4_r5"]["r4_violations"],
            rep["oracle"]["r4_r5"]["r5_violations"]) == (1, 1)   # REPORTED, not judged
    v, c6 = both(rep)
    assert v == c6 and v.startswith("not checkable: labels may not hold")


@pytest.mark.parametrize(("row", "isolated", "margin_ms"), [
    # min_t = v1 = T0-90, so min_t + W = T0-30.
    (("f-near", T0 - 30 * S, T0 - 29 * S), False, 0),                       # at the boundary
    (("f-near", T0 - 30 * S - MS, T0), True, 1),
    (("f-fut", T0 + DAY, None), True, (DAY - 30 * S) // MS),                # no Kafka time
    (("f-fut", T0 + DAY, T0 - 31 * S), True, 1000),                         # clamped below
    (("f-fut", T0 + DAY, T0), False, -30_000),                              # clamped above
    ((None, T0, T0 + DAY), True, (DAY - 30 * S) // MS),                      # keyless
    (("f-s1", _NOW + DAY, _NOW), True, (DAY - 30 * S) // MS),                # past S1
    (("f-in", T0 - 10 * S, T0 - 9 * S), False, -20_000),                    # C6 case 2
], ids=["at-boundary", "1ms-below", "null-kafka-time", "clamped-below", "clamped-above",
        "keyless", "past-s1-tolerance", "c6-case2-inside-window"])
def test_c6_case3_isolation_cases_where_c_holds_never_fail_without_isolation(
        spark, tmp_path, kept_up, row, isolated: bool, margin_ms: int) -> None:
    # A foreign bronze row in no silver batch: it cannot move any watermark (C6 case 2 is
    # the row inside the run's window). Isolation decides as before; without it, (c) judges.
    eid, t, k = row
    _df(spark, [(20, eid, t, k)]).write.format("delta").mode("append") \
        .save(kept_up.bronze_path)
    rules, rep, notes = check(spark, tmp_path, kept_up)
    iso = rep["oracle"]["isolation"]
    assert rules == set(), notes
    assert (iso["checkable"], iso["margin_ms"]) == (isolated, margin_ms)
    assert labels(rep)["condition"] == "c"
    v, c6 = both(rep)
    if isolated:
        assert v == "PASS"
    else:
        assert v.startswith("not checkable: isolation: not isolated")
    assert c6 == "PASS"                 # the C6 rule: (c) judges, and nothing is lost


# --- the D3.11 "smoke 4" shape ------------------------------------------------------------------

@pytest.mark.parametrize("shape", ["long", "short"])
def test_smoke4_shape_two_batches_span_decides(spark, tmp_path, shape: str) -> None:
    batches = SMOKE4_LONG if shape == "long" else SMOKE4_SHORT
    cfg = _cfg(_build(spark, tmp_path / "lake", batches, [], None))     # the real clock
    ids = [e for b in batches for _, e, _, _ in b]
    rules, rep, notes = check(spark, tmp_path, cfg, manifest_v3(ids=ids, late=[]))
    lab = labels(rep)
    assert rules == set(), notes                       # nothing lost in either shape
    assert lab["a"]["silver_batches"] == 2 and lab["c"]["holds"] is False   # weeks old
    if shape == "long":
        assert rep["late_found_ids"] == 3              # a0-a2 routed late, labelled on time
        assert (lab["b"]["holds"], lab["b"]["margin_ms"]) == (False, -20_000)
        assert (rep["oracle"]["r4_r5"]["r4_violations"],
                rep["oracle"]["r4_r5"]["r5_violations"]) == (3, 3)
        v, c6 = both(rep)
        assert v == c6 and v.startswith("not checkable: labels may not hold")
    else:
        assert rep["late_found_ids"] == 0
        assert (lab["b"]["holds"], lab["b"]["margin_ms"], lab["condition"]) \
            == (True, 10_000, "b")
        assert both(rep) == ("PASS", "PASS")
