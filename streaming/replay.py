"""Replay: re-check open DLQ rows under a newer rules version (Phase 3 slice 3, D3.8).

Runs as a batch job in the `spark-batch` container (read-write lake), started by the
laptop wrapper `e2e/replay_run.py` (`make replay`), which first stops nothing and starts
nothing itself: it refuses while the streaming job runs, lets the job finish a batch in
flight, and takes the writer lease (streaming/lease.py). Slice 3 plan, section 4:

    1. checks: the lease names this replay id; silver, late, resolutions and replays
       have Delta's log cleanup off in their JSON logs (D4.1); P == C == T (no silver
       batch in flight, the newest batch fully recorded); silver/late have origin +
       replay_id;
    2. the before cut (4 Delta versions) and the before counts;
    3. the selection: D_open rows (keyed, no resolution) at the before cut with
       reason_code in REASONS and rules_version < target; keyless rows are only counted,
       but for `unknown_schema_id` (below);
    4. the `started` row in _control/replays (insert-if-absent on replay_id + phase);
    5. re-check: each entry's ONE bronze row (by lineage), through the stream's own
       with_gates(target) and to_silver_rows, so a replayed row is built like a stream row;
    6. classify with the entry's own batch watermark: late iff event_time <= watermark_used;
    7. silver and late: insert-if-absent, origin = 'replay', replay_id, the entry's
       original silver_query_id / silver_batch_id;
    8. resolutions: insert-if-absent on dlq_key;
    9. end check (C and P unchanged), then the `completed` row with the after cut.

Healing (Phase 5, D5.4). An `unknown_schema_id` entry is an Avro message whose schema number the
job did not know. It is keyless, but its bytes are kept. If the job knows the number by now, the
message is decoded again from bronze's bytes, and goes on like any selected entry; the same rules
version will do. Three things are different, because nobody knew its event id until now:
    * the event may be there already, or two entries may hold it: the entry is resolved as
      `duplicate`, and no row is written;
    * its id may be open in the DLQ (a damaged copy): that entry is resolved too, `valid_copy`;
    * its time never fed the watermark (verify's R6d leaves these rows out).

Every commit carries commitInfo.userMetadata = "replay:<id>" (pinned, test_slice3_pins
U1), so verify can tell the replay's commits from anyone else's (R12h).

Re-runs: the same id after a crash re-reads its `started` row and selects at the SAME
before cut (time travel), so it picks the same rows; every write is insert-if-absent, so
it finishes the job. The same id once completed writes nothing. The replay never writes
the silver control table: the stream's guard and watermark are untouched.

Exit codes: 0 completed (or already completed), 1 unexpected failure, 2 refused.

Run (inside spark-batch):
    python -m streaming.replay --replay-id rp-1 --rules-version 2 --reasons bad_enum
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from common.logging_setup import setup_logging
from streaming import dlq, faults, gates, known_schemas, lease
from streaming import log_protection as lp
from streaming.config import (
    BronzeJobConfig,
    SilverJobConfig,
    delta_snapshot_partitions_from_env,
)
from streaming.start_guard import BronzeStartupError, read_checkpoint_state

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger("streaming.replay")

EXIT_OK, EXIT_FAILED, EXIT_REFUSED = 0, 1, 2
USER_METADATA_CONF = "spark.databricks.delta.commitInfo.userMetadata"
PHASE_STARTED, PHASE_COMPLETED = "started", "completed"
STEPS = ("started", "silver", "late", "resolutions", "completed")
REPLAY_VIEW = "valkyrie_replay_rows"


class ReplayRefused(Exception):
    """The replay must not run (exit 2): lease, in-flight batch, schema, lineage, ..."""


@dataclass(frozen=True)
class ReplayRequest:
    replay_id: str
    target: int
    reasons: tuple[str, ...]

    def __post_init__(self) -> None:
        if not self.replay_id or not self.replay_id.strip():
            raise ValueError("replay id must be non-blank")
        gates.check_version(self.target)
        if not self.reasons:
            raise ValueError("at least one reason code is needed")
        unknown = sorted(set(self.reasons) - set(gates.HARD_CODES))
        if unknown:
            raise ValueError(f"unknown reason codes {unknown}; known: {list(gates.HARD_CODES)}")

    def selection(self) -> str:
        """The selection as recorded in the `started` row (stable JSON)."""
        return json.dumps({"key_kind": dlq.KEY_KIND_ID, "reasons": sorted(set(self.reasons)),
                           "rules_version_below": self.target}, sort_keys=True)


@dataclass(frozen=True)
class Quiescent:
    """The silver checkpoint and control table, checked: P == C == T."""

    query_id: str
    committed: int


def user_metadata(replay_id: str) -> str:
    return f"replay:{replay_id}"


# --- checks ----------------------------------------------------------------------------

def check_quiescent(spark: SparkSession, cfg: SilverJobConfig) -> Quiescent:
    """P == C == T, else ReplayRefused (slice 3 plan 3.2: a batch in flight would re-run
    after the replay with a different D_open, breaking D2.4's same-plan rule)."""
    from streaming.bronze import table_txn_version

    st = read_checkpoint_state(cfg.checkpoint_path)
    if st.query_id is None or st.last_planned is None or st.last_committed is None:
        raise ReplayRefused(f"silver checkpoint {cfg.checkpoint_path} has no committed "
                            f"batch (query {st.query_id}, planned {st.last_planned}, "
                            f"committed {st.last_committed}): nothing a replay can build on")
    txn = table_txn_version(spark, cfg.control_path, st.query_id)
    if not st.last_planned == st.last_committed == txn:
        hint = ("start the job once so it finishes batch "
                f"{st.last_planned}, then stop it (make replay does this)"
                if st.last_planned == st.last_committed + 1 else "the job's own start-up "
                "guard decides this state")
        raise ReplayRefused(f"silver batch in flight or not recorded: planned (P) "
                            f"{st.last_planned}, committed (C) {st.last_committed}, control "
                            f"txn (T) {txn}; a replay needs P == C == T. {hint}")
    return Quiescent(st.query_id, st.last_committed)


def log_protected_tables(cfg: SilverJobConfig) -> dict[str, str]:
    """The tables a replay writes, by log-check's names (D4.1). It creates none."""
    return {"silver": cfg.table_path, "late": cfg.late_path,
            "resolutions": cfg.resolutions_path, "replays": cfg.replays_path}


def check_replay_columns(spark: SparkSession, cfg: SilverJobConfig) -> None:
    from streaming.schemas import DECODE_ERROR, RAW_BYTES, SCHEMA_ID
    from streaming.silver import REPLAY_FIELDS

    origin, avro = {f.name for f in REPLAY_FIELDS}, {RAW_BYTES.name, SCHEMA_ID.name}
    for what, path, need in (("silver", cfg.table_path, origin), ("late", cfg.late_path, origin),
                             ("bronze", cfg.bronze_path, {*avro, DECODE_ERROR.name}),
                             ("dead letter", cfg.dlq_path, avro)):
        missing = need - set(spark.read.format("delta").load(path).columns)
        if missing:
            raise ReplayRefused(f"{what} table {path} lacks {sorted(missing)}: start the "
                                "streaming job once so its start-up upgrade adds them (D3.8, "
                                "D5.4)")


# --- reads -----------------------------------------------------------------------------

def _at(spark: SparkSession, path: str, version: int | None) -> DataFrame:
    r = spark.read.format("delta")
    if version is not None:
        r = r.option("versionAsOf", int(version))
    return r.load(path)


def replay_rows(spark: SparkSession, cfg: SilverJobConfig,
                replay_id: str) -> dict[str, dict[str, Any]]:
    """{phase: row as dict} of this replay id in _control/replays."""
    from pyspark.sql import functions as F

    rows = (spark.read.format("delta").load(cfg.replays_path)
            .where(F.col("replay_id") == replay_id).collect())
    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        if r["phase"] in out:
            raise ReplayRefused(f"replay {replay_id} has two {r['phase']} rows")
        out[r["phase"]] = r.asDict()
    return out


def open_entries(spark: SparkSession, cfg: SilverJobConfig, dlq_v: int | None,
                 res_v: int | None) -> DataFrame:
    """The open entries a replay may resolve, at the given versions: keyed ones and those with
    an unknown schema number, without a resolution."""
    d = _at(spark, cfg.dlq_path, dlq_v).where(dlq.replayable())
    if res_v is None:
        return d
    r = _at(spark, cfg.resolutions_path, res_v).select("dlq_key")
    return d.join(r, "dlq_key", "left_anti")


def selected_entries(open_: DataFrame, req: ReplayRequest) -> DataFrame:
    from pyspark.sql import functions as F

    return open_.where(F.col("reason_code").isin(*req.reasons)
                       & ((F.col("rules_version") < F.lit(req.target))
                          | (dlq.healing() & (F.col("rules_version") == F.lit(req.target)))))


def keyless_matching(spark: SparkSession, cfg: SilverJobConfig, req: ReplayRequest,
                     dlq_v: int | None) -> int:
    from pyspark.sql import functions as F

    return (_at(spark, cfg.dlq_path, dlq_v)
            .where(~dlq.replayable()
                   & F.col("reason_code").isin(*req.reasons)
                   & (F.col("rules_version") < F.lit(req.target))).count())


def table_counts(spark: SparkSession, cfg: SilverJobConfig, silver_v: int | None,
                 late_v: int | None, dlq_v: int | None, res_v: int | None) -> dict[str, int]:
    """|S|, |L|, |D_open| and |D_open| per reason at the given versions."""
    from pyspark.sql import functions as F

    out = {"silver_rows": _at(spark, cfg.table_path, silver_v).count(),
           "late_rows": _at(spark, cfg.late_path, late_v).count()}
    by_reason = (open_entries(spark, cfg, dlq_v, res_v).groupBy("reason_code")
                 .agg(F.count(F.lit(1)).alias("n")).collect())
    out["d_open"] = sum(int(r["n"]) for r in by_reason)
    for r in by_reason:
        out[f"d_open:{r['reason_code']}"] = int(r["n"])
    return out


# --- the re-check --------------------------------------------------------------------

def rebuild(spark: SparkSession, cfg: SilverJobConfig, sel: DataFrame, req: ReplayRequest,
            inserted_at: datetime, schemas: Mapping[int, str]) -> DataFrame:
    """Each selected entry's bronze row, re-gated under the target version and shaped like
    a stream row (to_silver_rows), plus `_passed`, `_late`, `_healed` and the entry's dlq_key.
    `_copy` numbers the passing rows of one event id: a keyed entry first, then by offset.

    Refuses unless every entry has exactly ONE bronze row (R0 lineage) with the message the DLQ
    holds, and is still keyed (the parse is deterministic; an unknown number never was).
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    from streaming.bronze import decode_again
    from streaming.silver import (
        ORIGIN_REPLAY,
        QUALITY_FLAGS,
        REASON,
        key_ok,
        to_silver_rows,
        with_gates,
    )

    lineage = ("kafka_topic", "kafka_partition", "kafka_offset")
    message = F.coalesce(F.col("raw_bytes"), F.col("raw_value").cast("binary"))
    entries = sel.select(*lineage, "dlq_key", F.col("event_id").alias("_dlq_event_id"),
                         message.alias("_dlq_message"), dlq.healing().alias("_healed"),
                         F.col("silver_query_id").alias("_qid"),
                         F.col("silver_batch_id").alias("_bid"),
                         F.col("watermark_used").alias("_wm"))
    bronze = spark.read.format("delta").load(cfg.bronze_path)
    joined = entries.join(bronze, list(lineage), "left").persist()
    try:
        bad = joined.groupBy("dlq_key").agg(
            F.count(message).alias("n"),
            F.max(F.when(message.isNull() | (message != F.col("_dlq_message")), 1))
            .alias("diff"),
            F.max(F.when(~F.col("_healed") & (
                ~key_ok() | (F.col("event_id") != F.col("_dlq_event_id"))), 1))
            .alias("unkeyed")).where((F.col("n") != 1) | F.col("diff").isNotNull()
                                     | F.col("unkeyed").isNotNull()).limit(5).collect()
        if bad:
            raise ReplayRefused(
                "lineage broken: every selected DLQ entry needs exactly one bronze row "
                "(topic, partition, offset) with the same message and event_id, still "
                f"keyed; e.g. {[(r['dlq_key'], r['n'], r['diff'], r['unkeyed']) for r in bad]}")
        gated = with_gates(joined.where(~F.col("_healed")).unionByName(
            decode_again(joined.where(F.col("_healed")), schemas)), req.target)
        rows = (to_silver_rows(gated, "placeholder", -1, inserted_at,
                               keep=(QUALITY_FLAGS.name, REASON, "dlq_key", "_qid", "_bid",
                                     "_wm", "_healed"))
                .withColumn("silver_query_id", F.col("_qid"))
                .withColumn("silver_batch_id", F.col("_bid").cast("long"))
                .withColumn("origin", F.lit(ORIGIN_REPLAY))
                .withColumn("replay_id", F.lit(req.replay_id))
                .withColumn("_passed", F.col(REASON).isNull())
                .withColumn("_late", F.coalesce(F.col("event_time") <= F.col("_wm"),
                                                F.lit(False)))
                .withColumn("_copy", F.when(F.col("_passed"), F.row_number().over(
                    Window.partitionBy("event_id", "_passed").orderBy("_healed", *lineage)))))
        return rows.persist()
    finally:
        joined.unpersist()


def _accepted_ids(spark: SparkSession, cfg: SilverJobConfig) -> DataFrame:
    from pyspark.sql import functions as F

    cols = ("event_id", "origin", "replay_id")
    s = spark.read.format("delta").load(cfg.table_path).select(*cols) \
        .withColumn("_table", F.lit("silver"))
    late = spark.read.format("delta").load(cfg.late_path).select(*cols) \
        .withColumn("_table", F.lit("late"))
    return s.unionByName(late)


def _merge_insert(spark: SparkSession, path: str, rows: DataFrame, columns: list[str],
                  on: str, expected: int) -> int:
    """Insert-only MERGE of exactly `expected` new rows (else DlqWriteError)."""
    if expected == 0:
        return 0
    rows.select(*columns).createOrReplaceTempView(REPLAY_VIEW)
    cols = ", ".join(f"`{c}`" for c in columns)
    vals = ", ".join(f"s.`{c}`" for c in columns)
    r = spark.sql(f"MERGE INTO delta.`{path}` t USING {REPLAY_VIEW} s ON {on} "
                  f"WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals})").first()
    inserted = int(r["num_inserted_rows"]) if r is not None else 0
    if inserted != expected:
        raise dlq.DlqWriteError(f"replay MERGE into {path} inserted {inserted} rows, planned "
                                f"{expected}: a second writer?")
    return inserted


def _replays_row(spark: SparkSession, cfg: SilverJobConfig, req: ReplayRequest, phase: str,
                 counts: dict[str, int], committed: int, cut: Any, at: datetime) -> int:
    df = spark.createDataFrame([(
        req.replay_id, phase, req.target, req.selection(),
        {k: int(v) for k, v in counts.items()}, int(committed),
        cut.silver, cut.late, cut.dlq, cut.resolutions, at)], dlq.REPLAYS_SCHEMA)
    return _merge_insert(spark, cfg.replays_path, df, list(dlq.REPLAYS_SCHEMA.fieldNames()),
                         "t.replay_id = s.replay_id AND t.phase = s.phase", 1)


@dataclass(frozen=True)
class _CutVersions:
    silver: int | None
    late: int | None
    dlq: int | None
    resolutions: int | None


def run_replay(spark: SparkSession, cfg: SilverJobConfig, req: ReplayRequest, *,
               schemas: Mapping[int, str] | None = None, now: datetime | None = None,
               after_step: Callable[[str], None] | None = None) -> dict[str, Any]:
    """The replay (module docstring). Returns a summary; raises ReplayRefused (exit 2).

    `schemas`: number -> Avro schema, what the job knows now (streaming/known_schemas.py).
    `after_step(name)` is called after each write step (STEPS); tests raise from it to
    crash the replay at that point (like the D2.4 crash tests).
    """
    from pyspark.sql import functions as F

    from streaming.silver import read_cut
    from streaming.spark_session import allow_recorded_cut_reads

    allow_recorded_cut_reads(spark)          # a resumed replay reads its recorded cut (D2 B)

    hook = after_step or (lambda _step: None)
    try:
        lease.check_held_by(cfg.lease_path, req.replay_id)
    except lease.LeaseError as exc:
        raise ReplayRefused(str(exc)) from None
    if problems := lp.unprotected(log_protected_tables(cfg)):
        raise ReplayRefused(lp.refusal("replay", problems))
    q = check_quiescent(spark, cfg)
    check_replay_columns(spark, cfg)
    existing = replay_rows(spark, cfg, req.replay_id)
    for phase, row in existing.items():
        if (row["target_rules_version"], row["selection"]) != (req.target, req.selection()):
            raise ReplayRefused(f"replay id {req.replay_id} already has a {phase} row with "
                                f"target {row['target_rules_version']} and selection "
                                f"{row['selection']}; this request differs: use a new id")
    if PHASE_COMPLETED in existing:
        log.info("replay already completed: nothing to do", extra={"fields": {
            "replay_id": req.replay_id}})
        return {"replay_id": req.replay_id, "status": "already_completed",
                "counts": dict(existing[PHASE_COMPLETED]["counts"])}

    if PHASE_STARTED in existing:
        st = existing[PHASE_STARTED]
        if int(st["silver_checkpoint_committed"]) != q.committed:
            raise ReplayRefused(f"replay {req.replay_id} started at committed batch "
                                f"{st['silver_checkpoint_committed']}, now {q.committed}: "
                                "the stream ran in between (the lease should have stopped "
                                "it)")
        before = _CutVersions(st["silver_version"], st["late_version"], st["dlq_version"],
                              st["resolutions_version"])
        before_counts = {k: int(v) for k, v in st["counts"].items()}
        started_at = st["recorded_at"]
        resumed = True
    else:
        c = read_cut(cfg)
        before = _CutVersions(c.silver, c.late, c.dlq, c.resolutions)
        before_counts = table_counts(spark, cfg, before.silver, before.late, before.dlq,
                                     before.resolutions)
        sel_n = selected_entries(open_entries(spark, cfg, before.dlq, before.resolutions),
                                 req).count()
        before_counts["selected"] = sel_n
        before_counts["not_replayable_keyless"] = keyless_matching(spark, cfg, req,
                                                                   before.dlq)
        started_at = (now or datetime.now(UTC))
        resumed = False

    meta = user_metadata(req.replay_id)
    spark.conf.set(USER_METADATA_CONF, meta)
    try:
        if not resumed:
            _replays_row(spark, cfg, req, PHASE_STARTED, before_counts, q.committed, before,
                         started_at)
        hook("started")

        sel = selected_entries(open_entries(spark, cfg, before.dlq, before.resolutions), req)
        rows = rebuild(spark, cfg, sel, req, started_at, schemas or {})
        try:
            every = rows.where(F.col("_passed"))
            acc = _accepted_ids(spark, cfg)
            present = every.select("event_id", "_healed").join(acc, "event_id").persist()
            try:
                other = present.where(
                    F.col("origin").isNull() | (F.col("origin") != F.lit("replay"))
                    | (F.col("replay_id") != F.lit(req.replay_id)))
                present_other = (other.where(~F.col("_healed"))
                                 .select("event_id").limit(5).collect())
                if present_other:
                    raise ReplayRefused(
                        "ids that now pass are already in silver or late, written by "
                        f"someone else: {[r['event_id'] for r in present_other]} (R9 "
                        "broken; nothing written by this step)")
                theirs = {r["event_id"] for r in other.select("event_id").distinct().collect()}
                already = {r["event_id"] for r in
                           present.select("event_id").distinct().collect()} - theirs
            finally:
                present.unpersist()
            # Copies of an event that is there, or that another entry of this replay brings.
            is_copy = F.col("_copy") > 1
            if theirs:
                is_copy = is_copy | F.col("event_id").isin(*theirs)
            copies, passed = every.where(is_copy), every.where(~is_copy)
            n_copies = copies.count()
            agg = passed.agg(F.count(F.lit(1)).alias("passed"),
                             F.sum(F.when(F.col("_late"), 1).otherwise(0)).alias("to_late")
                             ).first()
            n_passed = int(agg["passed"] or 0)
            n_late = int(agg["to_late"] or 0)
            silver_cols = spark.read.format("delta").load(cfg.table_path).columns
            late_cols = spark.read.format("delta").load(cfg.late_path).columns
            new = passed.where(~F.col("event_id").isin(*already)) if already else passed
            new_silver = new.where(~F.col("_late"))
            new_late = (new.where(F.col("_late"))
                        .withColumn("watermark_used", F.col("_wm"))
                        .withColumn("lag_behind_wm_ms",
                                    F.floor((F.unix_micros("_wm") - F.unix_micros("event_time"))
                                            / 1000).cast("long")))
            s_expected = new_silver.count()
            l_expected = new_late.count()
            s_ins = _merge_insert(spark, cfg.table_path, new_silver, silver_cols,
                                  "t.event_id = s.event_id", s_expected)
            hook("silver")
            l_ins = _merge_insert(spark, cfg.late_path, new_late, late_cols,
                                  "t.event_id = s.event_id", l_expected)
            hook("late")

            res = passed.select(
                "dlq_key", "event_id",
                F.when(F.col("_late"), F.lit("late")).otherwise(F.lit("silver"))
                .alias("resolved_to"), F.lit(dlq.RESOLVED_BY_REPLAY).alias("resolved_by"))
            healed = passed.where(F.col("_healed"))
            n_healed = healed.count()
            if n_copies or n_healed:
                there = _accepted_ids(spark, cfg).select(
                    "event_id", F.col("_table").alias("resolved_to"))
                res = res.unionByName(
                    copies.select("dlq_key", "event_id").join(there, "event_id")
                    .withColumn("resolved_by", F.lit(dlq.RESOLVED_BY_DUPLICATE)))
                # A damaged copy of a healed event, open under the event's own id.
                damaged = (open_entries(spark, cfg, before.dlq, before.resolutions)
                           .where(F.col("key_kind") == F.lit(dlq.KEY_KIND_ID))
                           .select("dlq_key", "event_id"))
                res = res.unionByName(
                    damaged.join(healed.select("event_id"), "event_id").join(there, "event_id")
                    .withColumn("resolved_by", F.lit(dlq.RESOLVED_BY_VALID_COPY)))
            res_rows = (res.select(
                "dlq_key", "event_id", "resolved_to", "resolved_by",
                F.lit(req.replay_id).alias("replay_id"),
                F.lit(req.target).cast("int").alias("rules_version_used"),
                F.lit(None).cast("string").alias("resolved_query_id"),
                F.lit(None).cast("long").alias("resolved_batch_id"),
                F.lit(started_at).cast("timestamp").alias("resolved_at")))
            n_res = res_rows.count()
            res_now = spark.read.format("delta").load(cfg.resolutions_path)
            res_other = (res_rows.alias("n").join(res_now.alias("o"), "dlq_key")
                         .where(F.col("o.replay_id").isNull()
                                | (F.col("o.replay_id") != F.lit(req.replay_id)))
                         .select("dlq_key").limit(5).collect())
            if res_other:
                raise ReplayRefused("entries already resolved by someone else: "
                                    f"{[r['dlq_key'] for r in res_other]}")
            res_new = res_rows.join(res_now.select("dlq_key"), "dlq_key", "left_anti")
            r_expected = res_new.count()
            r_ins = _merge_insert(spark, cfg.resolutions_path, res_new,
                                  list(dlq.RESOLUTIONS_SCHEMA.fieldNames()),
                                  "t.dlq_key = s.dlq_key", r_expected)
            hook("resolutions")
        finally:
            rows.unpersist()

        q_end = check_quiescent(spark, cfg)
        if (q_end.committed, q_end.query_id) != (q.committed, q.query_id):
            raise ReplayRefused(f"the silver checkpoint moved during the replay "
                                f"({q.committed} -> {q_end.committed}): no completed row")
        c = read_cut(cfg)
        after = _CutVersions(c.silver, c.late, c.dlq, c.resolutions)
        after_counts = table_counts(spark, cfg, after.silver, after.late, after.dlq,
                                    after.resolutions)
        counts = {**{f"after:{k}": v for k, v in after_counts.items()},
                  "selected": before_counts["selected"], "passed": n_passed + n_copies,
                  "to_silver": n_passed - n_late, "to_late": n_late,
                  "healed": n_healed, "duplicates": n_copies,
                  "damaged_copies_resolved": n_res - n_passed - n_copies,
                  "still_rejected": before_counts["selected"] - n_passed - n_copies,
                  "not_replayable_keyless": before_counts["not_replayable_keyless"],
                  "silver_inserted": s_ins, "late_inserted": l_ins,
                  "already_present": len(already),
                  "resolutions_inserted": r_ins,
                  "resolutions_already_present": n_res - r_ins}
        _replays_row(spark, cfg, req, PHASE_COMPLETED, counts, q.committed, after,
                     now or datetime.now(UTC))
        hook("completed")
    finally:
        spark.conf.unset(USER_METADATA_CONF)
    return {"replay_id": req.replay_id, "status": "completed", "resumed": resumed,
            "committed": q.committed, "before": before.__dict__, "after": after.__dict__,
            "before_counts": before_counts, "counts": counts}


def heap_peak_bytes(spark: SparkSession, wait_s: float = 20.0) -> int | None:
    """The driver's peakMemoryMetrics.JVMHeapMemory from this session's own REST endpoint
    (pinned, test_slice3_pins U3); None if it does not answer in time."""
    from common import spark_rest

    ui = spark.sparkContext.uiWebUrl
    if not ui:
        return None
    app = spark.sparkContext.applicationId
    deadline = time.monotonic() + wait_s
    while time.monotonic() < deadline:
        try:
            execs = spark_rest.get_json(f"{ui}/api/v1/applications/{app}/executors")
            driver = [e for e in execs if e.get("id") == "driver"]
            heap = (driver[0].get("peakMemoryMetrics") or {}).get("JVMHeapMemory") \
                if driver else None
            if heap:
                return int(heap)
        except spark_rest.SparkRestError:
            pass
        time.sleep(1)
    return None


def parse_args(argv: list[str] | None) -> ReplayRequest:
    p = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    p.add_argument("--replay-id", required=True)
    p.add_argument("--rules-version", type=int, required=True)
    p.add_argument("--reasons", required=True, help="comma-separated hard reason codes")
    a = p.parse_args(argv)
    return ReplayRequest(a.replay_id, a.rules_version,
                         tuple(r.strip() for r in a.reasons.split(",") if r.strip()))


def main(argv: list[str] | None = None) -> int:
    setup_logging(os.environ.get("LOG_LEVEL", "INFO"), component="replay")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    try:
        req = parse_args(argv)
    except ValueError as exc:
        log.error("replay refused", extra={"fields": {"error": str(exc)}})
        return EXIT_REFUSED
    try:
        faults.configure(process="replay")   # test-only hooks: inert unless set (slice 5)
    except faults.FaultSetupError as exc:
        log.error("replay refused", extra={"fields": {"error": str(exc)}})
        return EXIT_REFUSED
    cfg = SilverJobConfig.from_env()
    from streaming.spark_session import build_spark

    spark = build_spark("valkyrie-replay", os.environ.get("SPARK_MASTER", "local[2]"),
                        os.environ.get("SPARK_DRIVER_MEMORY", "1g"), shuffle_partitions=4,
                        delta_snapshot_partitions=delta_snapshot_partitions_from_env())
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.monotonic()
    code = EXIT_OK
    summary: dict[str, Any] = {}
    try:
        known = known_schemas.load(BronzeJobConfig.from_env().checkpoint_path)
        summary = run_replay(spark, cfg, req, schemas={n: k.schema for n, k in known.items()},
                             after_step=faults.step_hook("replay", req.replay_id))
    except (ReplayRefused, BronzeStartupError) as exc:
        log.error("replay refused", extra={"fields": {"replay_id": req.replay_id,
                                                      "error": str(exc)}})
        code = EXIT_REFUSED
    except Exception as exc:  # noqa: BLE001 (report, exit 1)
        log.error("replay failed", extra={"fields": {
            "replay_id": req.replay_id, "error_type": type(exc).__name__,
            "error": str(exc).strip().splitlines()[0][:500] if str(exc).strip() else ""}})
        code = EXIT_FAILED
    heap = heap_peak_bytes(spark)
    if code == EXIT_OK:
        log.info("replay completed" if summary.get("status") == "completed"
                 else "replay already completed", extra={"fields": {
                     **summary, "duration_ms": int((time.monotonic() - t0) * 1000),
                     "jvm_heap_peak_bytes": heap}})
    else:
        log.info("replay memory", extra={"fields": {"jvm_heap_peak_bytes": heap}})
    spark.stop()
    return code


if __name__ == "__main__":
    sys.exit(main())
