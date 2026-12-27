"""Compare the bronze and silver Delta tables against one simulator run manifest.

The topic contains many runs (and test messages), so raw row counts are
meaningless. Instead we take the manifest's acknowledged event_ids (ground
truth) and check, for exactly those ids:

    missing     ids in the manifest but not in bronze           -> data loss
    duplicates  ids that appear in more than one bronze row     -> double counting
    per-match   rows per match vs manifest counts

and, for the whole table, rule R0 (DECISIONS D2.2):

    duplicate_kafka_offsets  rows sharing (kafka_topic, kafka_partition,
                             kafka_offset). Bronze holds one row per Kafka
                             message, so this must be 0. Duplicate *event ids*
                             are expected in bronze; a duplicate *offset* means
                             the sink wrote one message twice.
    null_kafka_offset_rows   rows where any of the three is NULL. Every Kafka
                             message has all three, so this must be 0 too: such
                             a row cannot be tied to one message, and SQL
                             DISTINCT would silently treat NULLs as equal.
    run_rows                 (manifest v5, Phase 4 slice 5a, D4.4) the run's bronze rows:
                             rows inside the manifest's Kafka offset ranges that carry a
                             run id, plus the bad messages found by offset. Must equal
                             messages_delivered (copies included): one row per message.
                             The copies' rows are then expected duplicates: only
                             duplicates beyond them count for --fail-on-duplicates.

The table is read through Delta at one pinned version (`table_version` in the
report), so every number comes from the same snapshot. Only committed data is
visible. `--versions V0,V1` also reports the row count at those versions (time
travel), used by smoke-restart to cross-check its Delta-log count.

Silver + late (--layer silver|all; DECISIONS D2.3, D2.4). With C = the run's ids,
S = silver ids from C, L = late ids from C. Always FAIL:
    R1 in_both_ids          S ∩ L must be empty (and no id in both tables at all)
    R2 missing_ids          S ∪ L must be C (nothing lost)
    R3 duplicate rows       an id of the run twice in silver or twice in late;
                            any event_id twice in the whole silver or late table
    R7 null_key_rows        a silver or late row with NULL event_id or event_time
    ids_not_in_bronze       silver/late ids that bronze does not have
Oracle rules R4-R6 (slice 5, D2.5; pure parts in streaming/oracle.py):
    R4 L ⊆ may_drop ids, R5 keep ids ⊆ S. Judged only when three gates hold,
       in this order: the W check (manifest assumed_watermark_s == the one W
       recorded for the run's batches), the labels (Phase 4 slice 2, D4.2: one
       silver batch, or the run's own span under W, or every keep row's batch
       started less than W after it) and isolation (no foreign bronze row could
       have moved a watermark past one of the run's events). Otherwise "not
       checkable". Their counts are reported whenever the W check holds.
       C6 (D4.2, adopted 2026-12-20, switched on in Phase 4 slice 5a): when the
       labels hold by (c), isolation no longer decides (ISOLATION_DECIDES_UNDER_C).
    R6a-d the job against its own control table, for every slice-4 batch:
       late rows at or behind their batch's wm, silver rows ahead of it, the wm
       formula and its order, recorded m_k >= the clamped times it inserted.
    Timing evidence (G, per very event, slight margin) is reported, not judged.
Pinned to what silver has consumed (its newest committed batch C ended at bronze
version V, so it has read bronze versions < V):
    silver rows + late rows (excluding batches > C of the current query) ==
        distinct keyed event_ids of bronze@V-1  (only if no id's copies are > H days apart)
    sum(control excluded_total) == keyless rows of bronze@V-1
    control batch ids of the current query == 0..C (one row per batch)
These print "not checkable" (never "pass") when the preconditions do not hold.
Phase 3 (slice 1; pure parts in streaming/oracle_dlq.py). With D = the dead-letter
table, D_open = its keyed rows without a resolution:
    R8 per Phase 3 control row, the equations of plan 2.5 add up
    R9 at batch C's recorded cut (its control row's silver/late/dlq/resolutions
       versions, addendum B): S, L, D_open pairwise disjoint; no dlq_key twice; no
       keyed event_id twice in D; resolved ids in S or L. Versions written after the
       cut are reported (`versions_after_cut`), not judged.
    The consistency balance above becomes silver + late + D_open keyed (upto C) ==
       distinct keyed bronze ids, plus DLQ keyless rows (upto C) == sum keyless_rows
       of Phase 3 batches (plan 2.8's R9 balances, kept here so one fault -> one rule).
    R10 good data is never dead-lettered (manifests v1-v3 are good data; manifest v4,
       with deliberate bad data, is slice 2). R10a: no DLQ row carries a manifest id.
       R10b: no DLQ row sits at offsets only this run wrote (a partition whose
       count == max - min + 1); rows in ranges other producers shared are counted and
       reported as not checkable. Pure verdict: oracle_dlq.r10_verdicts.
    dlq_rows_for_run  every DLQ row R10 looked at (by id + own + shared offsets); the
       good-data smokes report it and must show 0.
Phase 3 slice 2 (manifest v4 with bad_data, D3.7; pure verdicts in oracle_dlq.py):
    bronze R1 finds a bad message whose id is not readable (half a message, a missing or
       blank id) by its (topic, partition, offset) from bad_events; every other by id.
    R2 on v4 (C7): S ∪ L == C - (ids the manifest expects in the DLQ). R10a/R10b then
       judge the ids/offsets NOT expected in the DLQ.
    R10c every expected rejection is in the DLQ (expected dlq_key and reason_code).
    R10d the expected flags == quality_flags on the run's S ∪ L rows (none on good rows).
    R11 verify's own gates (streaming/oracle_gates.py, stdlib) on the run's bronze rows
       == the run's DLQ rows and S ∪ L flags, under the rules version the run's batches
       recorded. Not checkable when an id has more than one bronze copy.
    R14 stranded valid copy: keyed D_open ids at batch C's cut with a consumed bronze
       copy that passes every hard rule (verify's gates), or dup_of_dlq + late_dup_of_dlq
       > 0 over Phase 3 batches.
    bad_evidence  per gate, the numbers e2e.smoke_bad's evidence table needs.
Phase 3 slice 3 (replay, D3.8; pure verdicts in streaming/oracle_replay.py):
    R12 the replay audit, lake-wide (oracle_replay's docstring: R12a-i), with verify's
       own gates under each replay's target version. Not checkable without a replays
       table.
    Replay-aware rules (a correct replay must not fail them): R2 on v4 subtracts the
       resolved ids from the expected DLQ ids; R11 judges a row with a resolution under
       its rules_version_used; R9, R14 and their cut use the NEWEST cut, a Phase 3
       control row's or a completed replay's (R12i checks that cuts are ordered).
    R12 scope (slice 3 part 2): R12a, c, d, e, f, i run lake-wide every time; R12b, g, h
       (time travel to each replay's cuts) run for the replays in scope. Default: the
       replays newer than the one in the state file (--r12-state, common/r12_state.py;
       no usable file: every replay). --replay-id X: only X. --all-replays: every replay
       (a full audit). Verify never writes the state file; the e2e host does, after a
       PASS. Called as a library (verify_silver, the Spark tests), the scope is "all".
R10c, R10d, R11 and R14 run for every manifest version (a good-data run expects no DLQ
row and no flag). A v4 manifest whose bad_events list was left out is refused (exit 2).
The key check follows the job's (C3): a blank event_id is no key.

Phase 4 slice 5a (manifest v5 copies, D4.4): R0 above counts the run's bronze rows. R10a
and R10b leave out the DLQ keys of the manifest's bad copies (`id:<event_id>`), and R10c
judges them: a bad_first copy must have its keyed DLQ row with the expected reason_code;
a valid_first copy must have none (the job counts it as rejected_dup_of_accepted;
reported). A run with bad copies is a bad-data run for R4/R5 (oracle.w_gate). R11 is not
checkable for a run with copies (an id with more than one bronze copy), as before.

Phase 4 slice 5b (a valid copy resolves the open DLQ entry, D3.1, D4.5; pure parts in
oracle_dlq.r15_check): R15. For a run with bad copies: each bad_first id has one row in
S ∪ L, its DLQ entry `id:<event_id>`, and exactly one `valid_copy` resolution naming that
row's table and (query, batch); each valid_first id has one row and no resolution; no
other run id has a `valid_copy` resolution. Lake-wide, every `valid_copy` resolution must
match its keyed DLQ row and its one stream row. Not checkable for a run without bad copies
(unless the lake-wide part FAILs). R14 is unchanged and now PASSes on such runs.

Phase 5 (D5.4; pure parts in streaming/oracle_avro.py). verify decodes every Avro message of the
run from bronze's raw_bytes itself, with another library than the job:
    R16  the bytes against what the job made of them, the run's schema number and format, and
         `assists` in S ∪ L against the manifest (oracle_avro.r16).
    An event whose schema number was unknown when it came in has no id in bronze. Once the job
    knows the number, verify reads the id from the bytes (`readable_now`), so the event counts as
    delivered (R2 still wants it in S ∪ L: a replay has to bring it). What such a replay wrote is
    left out of R6d (its time never fed a watermark) and is counted with the bronze ids. Where such
    a run has planted damages, their expected keys do not hold (nobody could read an id): R10c and
    R15 are not checkable.

Accepts manifest v1-v8 (see common/manifest_reader.py).

Duplicate event ids are always *reported*. They only cause FAIL with
--fail-on-duplicates: bronze deliberately keeps duplicates (same seed sent
twice, D1.14) until silver dedupes them, so plain verification must not hide
them behind a failure. Missing ids and duplicate offsets always FAIL.

Usage (inside the Spark container):
    python -m streaming.verify_manifest --manifest manifests/run_X.json
    python -m streaming.verify_manifest --manifest ... --fail-on-duplicates
    python -m streaming.verify_manifest --manifest ... --layer silver
    python -m streaming.verify_manifest --manifest ... --all-replays
    python -m streaming.verify_manifest --manifest ... --layer gold
    python -m streaming.verify_manifest --manifest ... --layer all --gold

R13 (Phase 3 slice 4, D3.9): the newest completed gold run, recomputed by verify on its own
(streaming/oracle_gold.py, stdlib; this module never imports streaming/gold.py) from S ∪ L
at the run's recorded cut, plus the run audit, the cut check (a recorded control or replay
cut), the counts, the txn of each recorded table version and no later version. It runs
with --layer gold, and with --layer all only when --gold is given. Not checkable (no gold
run) is exit 2 with --layer gold, never PASS.

Exit code: 0 PASS, 1 FAIL, 2 unusable manifest or unusable arguments, or R13 not
checkable when gold was asked for (and nothing FAILed).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from datetime import UTC, datetime, timedelta
from functools import reduce
from pathlib import Path
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from common import delta_log, r12_state
from common.logging_setup import setup_logging
from common.manifest_reader import Manifest, ManifestError, load_manifest
from streaming import dlq as dlq_mod
from streaming import oracle as orc
from streaming import oracle_avro as oav
from streaming import oracle_dlq as odl
from streaming import oracle_gates as ogt
from streaming import oracle_gold as ogd
from streaming import oracle_replay as orp
from streaming.spark_session import allow_recorded_cut_reads

log = logging.getLogger("streaming.verify_manifest")

DEFAULT_TABLE = "/data/lake/bronze/game_events"
DEFAULT_SILVER = "/data/lake/silver/game_events"
DEFAULT_CONTROL = "/data/lake/_control/silver_batches"
DEFAULT_LATE = "/data/lake/silver/late_events"
DEFAULT_SILVER_CHECKPOINT = "/data/checkpoints/silver"
DEFAULT_BRONZE_CHECKPOINT = "/data/checkpoints/bronze"
DEFAULT_DLQ = "/data/lake/silver/dead_letter"
DEFAULT_RESOLUTIONS = "/data/lake/_control/dlq_resolutions"
DEFAULT_REPLAYS = "/data/lake/_control/replays"
DEFAULT_R12_STATE = r12_state.CONTAINER_PATH
OFFSET_KEY = ("kafka_topic", "kafka_partition", "kafka_offset")
EPOCH_UTC = datetime(1970, 1, 1, tzinfo=UTC)
LAYERS = ("bronze", "silver", "all", "gold")
DEFAULT_GOLD = "/data/lake/gold"
# C6 (plan section 6, D4.2): adopted by the owner 2026-12-20, switched on in slice 5a.
ISOLATION_DECIDES_UNDER_C = False


def evaluate(report: dict[str, Any], fail_on_duplicates: bool) -> tuple[str, list[str]]:
    """Decide PASS/FAIL from a report. Returns (result, human-readable notes).

    Missing ids and duplicate Kafka offsets (R0) always fail. Duplicate event
    ids fail only if `fail_on_duplicates`.
    Manifest v5 (slice 5a): R0 also fails when the run's bronze rows != the messages
    delivered, and only duplicates beyond the manifest's copies count as duplicates.
    """
    notes: list[str] = []
    failed = False
    if "run_rows" in report and report["run_rows"] != report["messages_delivered"]:
        failed = True
        notes.append(f"R0: the run's bronze rows {report['run_rows']} != messages delivered "
                     f"{report['messages_delivered']} (copies included; manifest v5)")
    if report["missing_ids"] > 0:
        failed = True
        notes.append(f"{report['missing_ids']} event ids are missing (data loss)")
    if report["duplicate_kafka_offsets"] > 0:
        failed = True
        notes.append(f"R0: {report['duplicate_kafka_offsets']} extra rows share a Kafka "
                     "(topic, partition, offset): one message was written twice")
    if report["null_kafka_offset_rows"] > 0:
        failed = True
        notes.append(f"R0: {report['null_kafka_offset_rows']} rows have a NULL Kafka topic, "
                     "partition or offset: they cannot be tied to one message")
    copies = int(report.get("expected_copy_rows") or 0)
    if report["duplicate_rows"] > 0 and copies and report["duplicate_rows"] <= copies:
        notes.append(f"{report['duplicate_rows']} duplicate rows: the manifest's "
                     f"{copies} copies (v5), not failing")
    elif report["duplicate_rows"] > 0:
        if fail_on_duplicates:
            failed = True
            notes.append(f"{report['duplicate_rows']} duplicate rows (--fail-on-duplicates)"
                         + (f", the manifest has {copies} copies" if copies else ""))
        else:
            notes.append(
                f"{report['duplicate_rows']} duplicate rows reported, not failing "
                "(expected in the bronze layer; use --fail-on-duplicates to enforce)"
            )
    return ("FAIL" if failed else "PASS"), notes


def latest_version(spark: SparkSession, table_path: str) -> int:
    """Newest committed version of a Delta table."""
    from delta.tables import DeltaTable

    return int(DeltaTable.forPath(spark, table_path).history(1).first()["version"])


def count_at(spark: SparkSession, table_path: str, version: int) -> int:
    """Row count of the table as of `version` (Delta time travel)."""
    return spark.read.format("delta").option("versionAsOf", version).load(table_path).count()


def readable_now(spark: SparkSession, bronze: DataFrame, reader: oav.Reader) -> DataFrame:
    """Bronze, with the event ids that verify can read by now: a message came in before the job
    knew its schema number, so bronze has no id for it, but its bytes (module docstring)."""
    if not reader.since or "decode_error" not in bronze.columns:
        return bronze
    rows = (bronze.where((F.col("decode_error") == oav.UNKNOWN)
                         & F.col("schema_id").isin(*reader.since))
            .select(*OFFSET_KEY, "raw_bytes").collect())
    found = [(*r[:3], got.event["event_id"]) for r in rows
             if (got := reader.read(r.raw_bytes)).event is not None]
    if not found:
        return bronze
    ids = spark.createDataFrame(found, RUN_OFFSET_SCHEMA + ", _read_id string")
    return (bronze.join(F.broadcast(ids), list(OFFSET_KEY), "left")
            .withColumn("event_id", F.coalesce("event_id", "_read_id")).drop("_read_id"))


def without_no_events(spark: SparkSession, bronze: DataFrame, dlq_path: str) -> DataFrame:
    """Bronze with parse_ok false where the job found that a message is no event, although its first
    part reads as one: two events in one message, from rules version 3 on (D5.7). The dead letter
    tells it, because bronze does not know the rules version; R11 judges the job's decision."""
    if not _is_delta(spark, dlq_path):
        return bronze
    none = (_at(spark, dlq_path).where((F.col("key_kind") == dlq_mod.KEY_KIND_OFFSET)
                                       & F.array_contains("reasons", "not_json"))
            .select(*OFFSET_KEY, F.lit(True).alias("_no_event")).distinct())
    return (bronze.join(none, list(OFFSET_KEY), "left")
            .withColumn("parse_ok", F.col("parse_ok") & F.col("_no_event").isNull())
            .drop("_no_event"))


def healed_ids(spark: SparkSession, resolutions_path: str) -> DataFrame:
    """Events that a replay brought from keyless entries (their schema number was unknown)."""
    if not _is_delta(spark, resolutions_path):
        return spark.createDataFrame([], "event_id string")
    return (_at(spark, resolutions_path).where(
        F.col("dlq_key").startswith("off:") & (F.col("resolved_by") == "replay"))
        .select("event_id").distinct())


def verify(spark: SparkSession, manifest_path: Path, table_path: str,
           versions: list[int] | None = None, bronze_checkpoint: str | None = None
           ) -> dict[str, Any]:
    """Compute the comparison report for one manifest. `bronze_checkpoint`: where the job keeps
    the schemas it knows; None: verify reads no Avro message whose number was unknown."""
    allow_recorded_cut_reads(spark)          # reads recorded cuts (D3.11 D1 A / D2 B)
    manifest = load_manifest(manifest_path)
    # v4: a bad message whose id is not readable is found by offset (slice 2).
    by_offset = [b for b in (manifest.bad_data.bad_events or {}).values()
                 if not b.id_readable] if manifest.bad_data else []
    skip = {b.event_id for b in by_offset}
    pairs = [(m, e) for m, e in manifest.event_pairs if e not in skip]
    expected = spark.createDataFrame(pairs, "match_id string, event_id string")
    version = latest_version(spark, table_path)
    rows = spark.read.format("delta").option("versionAsOf", version).load(table_path)
    reader = oav.Reader.beside(bronze_checkpoint) if bronze_checkpoint else oav.Reader({})
    rows = readable_now(spark, rows, reader)
    found_by_offset = 0
    missing_offsets: list[str] = []
    if by_offset:
        offs = spark.createDataFrame(
            [(manifest.topic, b.kafka_partition, b.kafka_offset) for b in by_offset],
            "kafka_topic string, kafka_partition int, kafka_offset long")
        hit = {(r.kafka_partition, r.kafka_offset) for r in
               rows.join(offs, list(OFFSET_KEY), "left_semi").select(*OFFSET_KEY).collect()}
        found_by_offset = len(hit)
        missing_offsets = [f"{manifest.topic}/{b.kafka_partition}/{b.kafka_offset}"
                           for b in by_offset if (b.kafka_partition, b.kafka_offset)
                           not in hit][:20]

    matched = rows.join(expected.select("event_id"), "event_id", "inner")
    per_id = matched.groupBy("event_id").count()
    missing_ids = [
        r.event_id for r in expected.join(per_id, "event_id", "left_anti").limit(20).collect()
    ]
    stats = per_id.agg(
        F.count("*").alias("found_unique"),
        F.coalesce(F.sum("count"), F.lit(0)).alias("rows_matched"),
        F.coalesce(F.sum(F.when(F.col("count") > 1, 1).otherwise(0)), F.lit(0))
        .alias("ids_duplicated"),
        F.coalesce(F.max("count"), F.lit(0)).alias("max_copies"),
    ).first()
    any_null = reduce(lambda a, b: a | b, [F.col(c).isNull() for c in OFFSET_KEY])
    table = rows.agg(
        F.count("*").alias("total"),
        F.coalesce(F.sum(F.when(~F.col("parse_ok"), 1).otherwise(0)), F.lit(0))
        .alias("unparsed"),
        F.coalesce(F.sum(F.when(any_null, 1).otherwise(0)), F.lit(0)).alias("null_offsets"),
    ).first()
    keyed = rows.where(~any_null)
    distinct_offsets = keyed.select(*OFFSET_KEY).distinct().count()

    expected_unique = len({event_id for _, event_id in pairs}) + len(by_offset)
    found_unique = int(stats["found_unique"]) + found_by_offset
    rows_matched = int(stats["rows_matched"])
    total = int(table["total"])
    report: dict[str, Any] = {
        "manifest": str(manifest_path),
        "manifest_version": manifest.version,
        "run_id": manifest.run_id,
        "seed": manifest.seed,
        "table_path": table_path,
        "table_version": version,
        "expected_unique_ids": expected_unique,
        "found_unique_ids": found_unique,
        "missing_ids": expected_unique - found_unique,
        "missing_examples": missing_ids + missing_offsets,
        "expected_by_offset": len(by_offset), "found_by_offset": found_by_offset,
        "rows_for_these_ids": rows_matched,
        "duplicate_rows": rows_matched - (found_unique - found_by_offset),
        "ids_with_duplicates": int(stats["ids_duplicated"]),
        "max_copies_of_one_id": int(stats["max_copies"]),
        "total_rows": total,
        "unparsed_rows": int(table["unparsed"]),
        "duplicate_kafka_offsets": total - int(table["null_offsets"]) - distinct_offsets,
        "null_kafka_offset_rows": int(table["null_offsets"]),
    }
    if manifest.messages_delivered is not None and manifest.kafka_offsets and manifest.topic:
        # v5: one bronze row per message of the run, copies included (R0, slice 5a)
        in_send = reduce(lambda x, y: x | y, [
            (F.col("kafka_partition") == p) & F.col("kafka_offset").between(r.min, r.max)
            for p, r in manifest.kafka_offsets.items()])
        by_id_in_send = (rows.where((F.col("kafka_topic") == manifest.topic) & in_send)
                         .join(expected.select("event_id"), "event_id", "left_semi").count())
        report.update(messages_delivered=manifest.messages_delivered,
                      run_rows=by_id_in_send + found_by_offset,
                      expected_copy_rows=manifest.copy_messages)
    if versions:
        report["version_counts"] = {str(v): count_at(spark, table_path, v) for v in versions}
    return report


def _keyed(df: Any) -> Any:
    return df.where(_job_key())


def _null_key(df: Any) -> Any:
    return F.coalesce(F.sum(F.when(F.col("event_id").isNull() | F.col("event_time").isNull(), 1)
                            .otherwise(0)), F.lit(0))


def _table_stats(df: Any) -> dict[str, int]:
    t = df.agg(F.count("*").alias("total"), F.count_distinct("event_id").alias("ids"),
               _null_key(df).alias("null_key")).first()
    return {"total": int(t["total"]), "duplicate_event_ids":
            int(t["total"]) - int(t["null_key"]) - int(t["ids"]), "null_key": int(t["null_key"])}


def verify_silver(spark: SparkSession, manifest_path: Path, silver_path: str, late_path: str,
                  control_path: str, checkpoint_path: str, bronze_path: str,
                  horizon_days: int, dlq_path: str | None = None,
                  resolutions_path: str | None = None,
                  replays_path: str | None = None,
                  r12_scope: dict[str, Any] | None = None,
                  bronze_checkpoint: str | None = None) -> dict[str, Any]:
    """Silver + late (+ DLQ) section of the report (see module docstring). Read-only.
    `bronze_checkpoint`: as in `verify`.

    r12_scope: {"mode": default|all|replay-id, "replay_id", "state", "state_note"} for
    R12b, g, h; None is "all" (every replay).

    dlq_path / resolutions_path default to the job's sibling folders of the late and
    control tables (streaming/config.py)."""
    from delta.tables import DeltaTable

    from streaming.start_guard import committed_source_offset, read_checkpoint_state

    allow_recorded_cut_reads(spark)          # reads recorded cuts (D3.11 D1 A / D2 B)
    dlq_path = dlq_path or str(Path(late_path).parent / "dead_letter")
    resolutions_path = resolutions_path or str(Path(control_path).parent / "dlq_resolutions")
    replays_path = replays_path or str(Path(control_path).parent / "replays")
    rep: dict[str, Any] = {"table_path": silver_path, "late_path": late_path}
    if not DeltaTable.isDeltaTable(spark, silver_path):
        rep["table_missing"] = True
        return rep
    if not DeltaTable.isDeltaTable(spark, late_path):
        rep["late_table_missing"] = True
        return rep
    manifest = load_manifest(manifest_path)
    # C7 (v4): the ids the manifest expects in the DLQ are not expected in S ∪ L.
    dlq_ids = manifest.expected_dlq_ids
    expected = spark.createDataFrame([(e,) for _, e in manifest.event_pairs
                                      if e not in dlq_ids], "event_id string").distinct()
    rep["expected_dlq_ids"] = len(dlq_ids)
    # Slice 3: an expected DLQ id with a resolution (a replay moved it) is expected in
    # S ∪ L instead. `expected` (the good ids) stays as it is for R10a/R10b.
    resolved = resolved_event_ids(spark, resolutions_path) & dlq_ids
    rep["expected_dlq_ids_resolved"] = len(resolved)
    expected_acc = expected.union(spark.createDataFrame(
        [(e,) for e in sorted(resolved)], "event_id string")).distinct() if resolved \
        else expected
    # Two tables are two snapshots, not one transaction (D5): a batch committing in
    # between can be half visible. e2e calls verify after silver caught up, when no
    # batch with rows is in flight. R1 cannot be faked by this: the job keeps the
    # tables disjoint at every commit. Bronze is read last, so it holds all they read.
    lv = latest_version(spark, late_path)
    late = spark.read.format("delta").option("versionAsOf", lv).load(late_path)
    sv = latest_version(spark, silver_path)
    silver = spark.read.format("delta").option("versionAsOf", sv).load(silver_path)
    reader = oav.Reader.beside(bronze_checkpoint) if bronze_checkpoint else oav.Reader({})
    bronze = readable_now(spark, spark.read.format("delta").option(
        "versionAsOf", latest_version(spark, bronze_path)).load(bronze_path), reader)
    bronze = without_no_events(spark, bronze, dlq_path)
    healed = healed_ids(spark, resolutions_path)

    def per_run(df: Any) -> tuple[Any, int, int]:
        per_id = df.join(expected_acc, "event_id").groupBy("event_id").count()
        st = per_id.agg(F.count("*").alias("found"),
                        F.coalesce(F.sum("count"), F.lit(0)).alias("rows")).first()
        return per_id.select("event_id"), int(st["found"]), int(st["rows"]) - int(st["found"])

    s_ids, s_found, s_dupes = per_run(silver)
    l_ids, l_found, l_dupes = per_run(late)
    union = s_ids.union(l_ids).distinct()
    expected_unique = expected_acc.count()
    found = union.count()
    s_tab, l_tab = _table_stats(silver), _table_stats(late)
    rep.update({
        "table_version": sv, "late_table_version": lv,
        "expected_unique_ids": expected_unique,
        "found_unique_ids": found,                       # |S ∪ L|
        "silver_found_ids": s_found, "late_found_ids": l_found,   # |S|, |L|
        "missing_ids": expected_unique - found,          # R2
        "missing_examples": [r.event_id for r in expected_acc.join(
            union, "event_id", "left_anti").limit(20).collect()],
        "in_both_ids": s_ids.join(l_ids, "event_id").count(),     # R1 (this run)
        "duplicate_rows": s_dupes + l_dupes,             # R3 (this run)
        "total_rows": s_tab["total"], "late_total_rows": l_tab["total"],
        "duplicate_event_ids": s_tab["duplicate_event_ids"],       # R3 (whole silver)
        "late_duplicate_event_ids": l_tab["duplicate_event_ids"],  # R3 (whole late)
        "ids_in_both_tables": silver.select("event_id").join(      # R1 (whole tables)
            late.select("event_id"), "event_id").distinct().count(),
        "null_key_rows": s_tab["null_key"] + l_tab["null_key"],     # R7
        "ids_not_in_bronze": silver.select("event_id").union(late.select("event_id")).join(
            bronze.select("event_id"), "event_id", "left_anti").distinct().count(),
    })
    # R2 on v4 (C7) is an equality: an id the manifest expects in the DLQ must not be in
    # S ∪ L either.
    open_ids = dlq_ids - resolved
    rep["dlq_ids_in_accepted"] = silver.select("event_id").union(late.select("event_id")).join(
        spark.createDataFrame([(e,) for e in open_ids], "event_id string"), "event_id",
        "left_semi").distinct().count() if open_ids else 0
    # Which send's copy was kept? (smoke-dupes: must be this manifest's send.)
    if manifest.kafka_offsets and manifest.topic:
        in_send = reduce(lambda x, y: x | y, [
            (F.col("kafka_partition") == part) & F.col("kafka_offset").between(r.min, r.max)
            for part, r in manifest.kafka_offsets.items()])
        cols = ["event_id", "kafka_topic", "kafka_partition", "kafka_offset"]
        rep["rows_from_this_send"] = silver.select(*cols).union(late.select(*cols)).join(
            expected, "event_id").where((F.col("kafka_topic") == manifest.topic) & in_send
                                        ).count()

    # Control is read after late and silver, so it holds a row for every batch whose
    # late or silver rows they show (the job writes the control row last).
    rep["oracle"] = oracle_section(spark, manifest, expected, silver, late, bronze,
                                   spark.read.format("delta").option(
                                       "versionAsOf", latest_version(spark, control_path))
                                   .load(control_path), healed)

    state = read_checkpoint_state(checkpoint_path)
    committed = committed_source_offset(checkpoint_path)
    rep["dlq"] = dlq_section(spark, manifest, expected, silver_path, late_path, control_path,
                             dlq_path, resolutions_path, state.query_id,
                             None if committed is None else committed[0], replays_path)
    consumed_v, consumed_reason = consumed_bronze_version(committed)
    rep["dlq"].update(slice2_section(
        spark, manifest, bronze, silver, late, control_path, dlq_path, resolutions_path,
        bronze_path, rep["dlq"], consumed_v, consumed_reason, reader))
    rep["dlq"]["r12"] = replay_section(spark, silver, late, control_path, dlq_path,
                                       resolutions_path, replays_path, silver_path,
                                       late_path, r12_scope, reader)
    rep["dlq"]["r15"] = r15_section(spark, manifest, silver, late, dlq_path,
                                    resolutions_path, rep["dlq"])
    if rep["dlq"].get("r16", {}).get("unknown_then") and (
            manifest.bad_copy_entries or (manifest.bad_data and manifest.bad_data.dlq_events())):
        rep["dlq"]["r10c"] = rep["dlq"]["r15"] = _not_checkable(
            "messages of this run came in before the job knew their schema number, so its planted "
            "damages could not have the keys that the manifest expects")

    # --- consistency, pinned to what silver has consumed --------------------------
    cons: dict[str, Any] = {"checkable": False}
    rep["consistency"] = cons
    if committed is None or committed[1] is None or not state.query_id:
        cons["reason"] = f"no committed silver batch with readable offsets in {checkpoint_path}"
        return rep
    c, offset = committed
    if offset.get("isStartingVersion") or "reservoirVersion" not in offset:
        cons["reason"] = f"batch {c} ended inside the initial snapshot: {offset}"
        return rep
    v = int(offset["reservoirVersion"])
    qid = state.query_id
    cons.update(query_id=qid, batch=c, bronze_versions_consumed_below=v,
                index=int(offset.get("index", -1)))
    if int(offset.get("index", -1)) != -1:
        cons["reason"] = f"batch {c} ended in the middle of bronze version {v}"
        return rep
    b = without_no_events(spark, spark.read.format("delta").option(
        "versionAsOf", v - 1).load(bronze_path), dlq_path)
    keyed = _keyed(b)
    spread = keyed.groupBy("event_id").agg(
        F.datediff(F.max(F.to_date("event_time")), F.min(F.to_date("event_time"))).alias("d")
    ).agg(F.coalesce(F.max("d"), F.lit(0)).alias("m")).first()["m"]
    control = spark.read.format("delta").load(control_path).where(
        (F.col("silver_query_id") == qid) & (F.col("batch_id") <= c))
    ctl = control.agg(F.count("*").alias("n"), F.count_distinct("batch_id").alias("ids"),
                      F.coalesce(F.min("batch_id"), F.lit(-1)).alias("lo"),
                      F.coalesce(F.max("batch_id"), F.lit(-1)).alias("hi"),
                      F.coalesce(F.sum("excluded_total"), F.lit(0)).alias("excl")).first()
    upto = ~((F.col("silver_query_id") == qid) & (F.col("silver_batch_id") > c))
    silver_upto, late_upto = silver.where(upto).count(), late.where(upto).count()
    dl = rep["dlq"]
    d_open_upto = d_keyless_upto = 0
    p3_keyless = int(dl.get("control_keyless_rows_phase3") or 0)
    if dl.get("dlq_table_exists"):
        d_all = spark.read.format("delta").load(dlq_path).where(upto)
        res_keys = spark.read.format("delta").load(resolutions_path).select("dlq_key")
        d_open_upto = (d_all.where(F.col("key_kind") == "event_id")
                       .join(res_keys, "dlq_key", "left_anti").count())
        d_keyless_upto = d_all.where(F.col("key_kind") == "offset").count()
    cons.update(
        checkable=True,
        bronze_rows=b.count(),
        bronze_keyed_distinct_ids=keyed.select("event_id").union(healed).distinct().count(),
        healed_ids=healed.count(),
        bronze_keyless_rows=b.count() - keyed.count(),
        max_copy_spread_days=int(spread), horizon_days=horizon_days,
        silver_rows_upto_batch=silver_upto, late_rows_upto_batch=late_upto,
        dlq_open_keyed_rows_upto_batch=d_open_upto, dlq_keyless_rows_upto_batch=d_keyless_upto,
        control_keyless_rows_phase3=p3_keyless,
        control_rows=int(ctl["n"]), control_distinct_batches=int(ctl["ids"]),
        control_batch_range=[int(ctl["lo"]), int(ctl["hi"])],
        control_excluded_total=int(ctl["excl"]),
    )
    cons["rows_checkable"] = cons["max_copy_spread_days"] <= horizon_days
    return rep


# --- Phase 3: DLQ, R8, R9 (slice 1) -------------------------------------------------

R8_FIELDS = ("silver_query_id", "batch_id", "rules_version", "rows_in", "keyed_unique",
             *sorted({t for _, terms in odl.R8_EQUATIONS for t in terms} - {"keyed_rows"}),
             "rejected_rows", "reject_counts", "silver_version", "late_version",
             "dlq_version", "resolutions_version")


def r10_counts(manifest: Manifest, expected: DataFrame, dlq: DataFrame,
               resolved: DataFrame) -> dict[str, Any]:
    """The numbers R10 judges (oracle_dlq.r10_verdicts): this run's rows in the DLQ.

    By id: every DLQ row (any key kind, resolved or not) with a manifest id. By offset:
    the rows NOT caught by id, inside a partition's [min, max] of the manifest, split
    into the run's own ranges (count == max - min + 1) and shared ones.
    v4 (slice 2): `expected` holds only the ids NOT expected in the DLQ, and the rows the
    manifest expects (their dlq_key) are left out of the offset count: R10c judges them.
    v5 (Phase 4 slice 5a): the bad copies' keys (`id:<event_id>`, either order) are left
    out the same way; R10c judges them too.
    `resolved` (dlq_key): a keyless entry that a replay resolved is no longer rejected (D5.4).
    """
    dlq = dlq.join(resolved.where(F.col("dlq_key").startswith("off:")), "dlq_key", "left_anti")
    keys: list[str] = []
    if manifest.bad_data is not None and manifest.topic:
        keys += [k for b in manifest.bad_data.dlq_events() if (k := b.dlq_key(manifest.topic))]
    keys += [c.dlq_key for c in manifest.bad_copy_entries]
    if keys:
        dlq = dlq.where(~F.col("dlq_key").isin(keys))
    by_id = dlq.join(expected, "event_id", "left_semi").select("dlq_key").distinct()
    out: dict[str, Any] = {
        "ids_listed": len(manifest.event_pairs),
        "by_id_rows": by_id.count(),
        "by_id_examples": [r.dlq_key for r in by_id.limit(odl.MAX_EXAMPLES).collect()],
        "own_rows": 0, "own_keyless": 0, "own_examples": [],
        "shared_rows": 0, "shared_keyless": 0}
    if not (manifest.kafka_offsets and manifest.topic):
        out.update(offsets_checkable=False,
                   offsets_reason="the manifest has no kafka_offsets (v1)")
        return out
    ranges = {int(p): r for p, r in manifest.kafka_offsets.items()}
    out["offsets_checkable"] = True
    out["ranges"] = {str(p): {"min": r.min, "max": r.max, "count": r.count,
                              "own": odl.own_range(r.min, r.max, r.count)}
                     for p, r in sorted(ranges.items())}
    in_send = reduce(lambda x, y: x | y, [
        (F.col("kafka_partition") == F.lit(p)) & F.col("kafka_offset").between(r.min, r.max)
        for p, r in ranges.items()])
    at = (dlq.where((F.col("kafka_topic") == manifest.topic) & in_send)
          .join(by_id, "dlq_key", "left_anti"))
    for r in at.groupBy("kafka_partition", "key_kind").count().collect():
        side = "own" if out["ranges"][str(r.kafka_partition)]["own"] else "shared"
        out[f"{side}_rows"] += int(r["count"])
        if r.key_kind == dlq_mod.KEY_KIND_OFFSET:
            out[f"{side}_keyless"] += int(r["count"])
    own_p = [p for p, r in ranges.items() if out["ranges"][str(p)]["own"]]
    if out["own_rows"] and own_p:
        out["own_examples"] = [r.dlq_key for r in at.where(F.col("kafka_partition").isin(own_p))
                               .select("dlq_key").limit(odl.MAX_EXAMPLES).collect()]
    return out


def dlq_section(spark: SparkSession, manifest: Manifest, expected: DataFrame,
                silver_path: str, late_path: str, control_path: str, dlq_path: str,
                resolutions_path: str, query_id: str | None,
                committed_batch: int | None, replays_path: str | None = None
                ) -> dict[str, Any]:
    """R8 over every control row, R9 at the newest cut, and this run's DLQ rows.

    The newest cut is batch C's control row's, or a completed replay's when that one is
    larger in every component (slice 3: a replay writes after batch C). Cuts that are not
    ordered make R9 not checkable here; R12i FAILs them."""
    from delta.tables import DeltaTable

    out: dict[str, Any] = {"dlq_path": dlq_path, "resolutions_path": resolutions_path}
    ctl = spark.read.format("delta").option(
        "versionAsOf", latest_version(spark, control_path)).load(control_path)
    if "rules_version" not in ctl.columns:
        out.update(dlq_table_exists=DeltaTable.isDeltaTable(spark, dlq_path),
                   phase3_batches=0, r8=odl.r8([]),
                   r9={"checkable": False, "reason": "no Phase 3 control row"})
        return out
    rows = [r.asDict() for r in ctl.select(*R8_FIELDS).collect()]
    p3 = [r for r in rows if r["rules_version"] is not None]
    out["phase3_batches"] = len(p3)
    out["r8"] = odl.r8(rows)
    out["control_keyless_rows_phase3"] = sum(
        int(r["keyless_rows"] or 0) for r in p3 if r["silver_query_id"] == query_id
        and committed_batch is not None and r["batch_id"] <= committed_batch)
    exists = DeltaTable.isDeltaTable(spark, dlq_path) and DeltaTable.isDeltaTable(
        spark, resolutions_path)
    out["dlq_table_exists"] = exists
    if not exists:
        out["r9"] = {"checkable": False, "reason": f"{dlq_path} or {resolutions_path} missing"}
        return out
    d_now = spark.read.format("delta").option(
        "versionAsOf", latest_version(spark, dlq_path)).load(dlq_path)
    out["dlq_total_rows"] = d_now.count()
    out["r10"] = r10 = r10_counts(manifest, expected, d_now,
                                  _at(spark, resolutions_path).select("dlq_key"))
    out["dlq_rows_for_run"] = r10["by_id_rows"] + r10["own_rows"] + r10["shared_rows"]
    cut_row = next((r for r in p3 if r["silver_query_id"] == query_id
                    and r["batch_id"] == committed_batch), None)
    if cut_row is None:
        out["r9"] = {"checkable": False, "reason": f"batch {committed_batch} of query "
                     f"{query_id} has no Phase 3 control row (no recorded cut)"}
        return out
    out["cut_batch"] = committed_batch
    cut = {k: cut_row[f"{k}_version"] for k in ("silver", "late", "dlq", "resolutions")}
    out["cut_source"] = f"control batch {committed_batch}"
    if None in cut.values():
        out["cut"] = cut
        out["r9"] = {"checkable": False, "reason": f"incomplete cut {cut}"}
        return out
    for rid, rcut in completed_replay_cuts(spark, replays_path):
        a, b = tuple(cut.values()), tuple(rcut[k] for k in cut)
        if all(x <= y for x, y in zip(a, b, strict=True)):
            if a != b:
                cut, out["cut_source"] = dict(rcut), f"replay {rid}"
        elif not all(x >= y for x, y in zip(a, b, strict=True)):
            out["cut"] = cut
            out["r9"] = {"checkable": False, "reason": f"cuts not ordered: {out['cut_source']}"
                         f" {cut} vs replay {rid} {rcut} (R12i)"}
            return out
    out["cut"] = cut

    def ids(path: str, v: int) -> DataFrame:
        return spark.read.format("delta").option("versionAsOf", v).load(path)

    s = ids(silver_path, cut["silver"]).select("event_id")
    lt = ids(late_path, cut["late"]).select("event_id")
    d = ids(dlq_path, cut["dlq"])
    res = ids(resolutions_path, cut["resolutions"]).select("dlq_key")
    keyed = d.where(F.col("key_kind") == "event_id")
    d_open = keyed.join(res, "dlq_key", "left_anti").select("event_id")
    resolved = keyed.join(res, "dlq_key", "left_semi").select("event_id")
    st = d.agg(F.count("*").alias("n"), F.count_distinct("dlq_key").alias("keys")).first()
    kst = keyed.agg(F.count("*").alias("n"),
                    F.count_distinct("event_id").alias("ids")).first()

    def both(a: DataFrame, b: DataFrame) -> int:
        return a.distinct().join(b.distinct(), "event_id").count()

    out["r9"] = {
        "checkable": True, "cut": cut,
        "s_and_d_open": both(s, d_open), "l_and_d_open": both(lt, d_open),
        "s_and_l": both(s, lt),
        "duplicate_dlq_keys": int(st["n"]) - int(st["keys"]),
        "duplicate_keyed_dlq_ids": int(kst["n"]) - int(kst["ids"]),
        "resolved_not_accepted": resolved.distinct().join(
            s.union(lt), "event_id", "left_anti").count(),
        "d_open_keyed_rows": d_open.count(), "dlq_rows": int(st["n"]),
    }
    # Reported, not judged (yet): versions written after the cut. A writer outside the
    # stream (or a tamper) shows here; R1-R3 read the latest versions and still see it.
    latest = {"silver": latest_version(spark, silver_path),
              "late": latest_version(spark, late_path),
              "dlq": latest_version(spark, dlq_path),
              "resolutions": latest_version(spark, resolutions_path)}
    out["versions_after_cut"] = {k: latest[k] - cut[k] for k in cut}
    return out


# --- Phase 3 slice 2: R10c, R10d, R11, R14 and the smoke-bad evidence ----------------------

RUN_OFFSET_SCHEMA = "kafka_topic string, kafka_partition int, kafka_offset long"
_RUN_COLS = ("kafka_topic", "kafka_partition", "kafka_offset", "event_id", "raw_value")
_CTL_FIELDS = ("silver_query_id", "batch_id", "rules_version", "rows_in", "reject_counts",
               "flag_counts", "dup_of_dlq", "late_dup_of_dlq")


def consumed_bronze_version(committed: tuple[int, dict] | None) -> tuple[int | None, str | None]:
    """The newest bronze version silver has consumed (its batch C ended at V: V - 1),
    or (None, why not). Same preconditions as the consistency section."""
    if committed is None or committed[1] is None:
        return None, "no committed silver batch with readable offsets"
    c, offset = committed
    if offset.get("isStartingVersion") or "reservoirVersion" not in offset:
        return None, f"batch {c} ended inside the initial snapshot"
    if int(offset.get("index", -1)) != -1:
        return None, f"batch {c} ended in the middle of a bronze version"
    return int(offset["reservoirVersion"]) - 1, None


def _utc(us: int | None) -> datetime | None:
    return None if us is None else EPOCH_UTC + timedelta(microseconds=int(us))


def _run_bronze_rows(spark: SparkSession, manifest: Manifest, bronze: DataFrame) -> list[Any]:
    """The run's bronze rows: by id, plus every bad message by (topic, partition, offset)
    (a half message or a missing / blank id cannot be found by id)."""
    bad = (manifest.bad_data.bad_events or {}) if manifest.bad_data else {}
    unreadable = {e for e, b in bad.items() if not b.id_readable}
    ids = spark.createDataFrame([(e,) for _, e in manifest.event_pairs if e not in unreadable],
                                "event_id string")
    has = set(bronze.columns)
    cols = [*_RUN_COLS, F.unix_micros("ingest_time").alias("ingest_us"),
            *(F.col(c) if c in has else F.lit(None).cast(t).alias(c)
              for c, t in (("raw_bytes", "binary"), ("decode_error", "string")))]
    out = bronze.join(ids, "event_id", "left_semi").select(*cols)
    if bad and manifest.topic:
        offs = spark.createDataFrame([(manifest.topic, b.kafka_partition, b.kafka_offset)
                                      for b in bad.values()], RUN_OFFSET_SCHEMA)
        out = out.unionByName(bronze.join(offs, list(OFFSET_KEY), "left_semi").select(*cols))
    return out.dropDuplicates(list(OFFSET_KEY)).collect()


def _judged(r: Any, reader: oav.Reader, rules_version: int, now: bool = False) -> ogt.Verdict:
    """verify's own verdict on a bronze row; for an Avro message from its bytes. `now`: with the
    schemas known by now, also where the number was unknown when the message came in."""
    text, error = r.raw_value, r.decode_error
    if r.raw_bytes is not None and (now or error != oav.UNKNOWN):
        read = reader.read(r.raw_bytes)
        text, error = read.text, read.error
    return ogt.classify(text, topic=r.kafka_topic, partition=int(r.kafka_partition),
                        offset=int(r.kafka_offset), ingest_time=_utc(r.ingest_us),
                        rules_version=rules_version, decode_error=error)


def _not_checkable(reason: str) -> dict[str, Any]:
    return {"checkable": False, "reason": reason}


def slice2_section(spark: SparkSession, manifest: Manifest, bronze: DataFrame,
                   silver: DataFrame, late: DataFrame, control_path: str, dlq_path: str,
                   resolutions_path: str, bronze_path: str, dl: dict[str, Any],
                   consumed_v: int | None, consumed_reason: str | None,
                   reader: oav.Reader) -> dict[str, Any]:
    """R10c, R10d, R11, R14 and R16 inputs, plus `bad_evidence` (see the module docstring)."""
    out: dict[str, Any] = {}
    ctl_df = spark.read.format("delta").option(
        "versionAsOf", latest_version(spark, control_path)).load(control_path)
    ctl_rows = ([r.asDict() for r in ctl_df.select(*_CTL_FIELDS).collect()]
                if "rules_version" in ctl_df.columns else [])
    if not dl.get("dlq_table_exists"):
        nc = _not_checkable("no DLQ table to look in")
        return {"r10c": nc, "r10d": nc, "r11": nc, "r14": nc, "r16": nc}
    dlq_now = spark.read.format("delta").option(
        "versionAsOf", latest_version(spark, dlq_path)).load(dlq_path)
    topic = manifest.topic or ""
    run = _run_bronze_rows(spark, manifest, bronze)
    run_offsets = [(r.kafka_topic, int(r.kafka_partition), int(r.kafka_offset)) for r in run]
    off_df = spark.createDataFrame(run_offsets, RUN_OFFSET_SCHEMA)
    act_dlq = dlq_now.join(off_df, list(OFFSET_KEY), "left_semi").select(
        "dlq_key", "key_kind", "reason_code", "reasons", "rules_version", "event_id",
        "silver_query_id", "silver_batch_id", "kafka_partition", "kafka_offset").collect()
    has_flags = "quality_flags" in silver.columns and "quality_flags" in late.columns
    acc_cols = ["event_id", "silver_query_id", "silver_batch_id", *OFFSET_KEY,
                "quality_flags" if has_flags else F.lit(None).cast("array<string>")
                .alias("quality_flags"),
                F.col("assists") if "assists" in silver.columns and "assists" in late.columns
                else F.lit(None).cast("int").alias("assists")]
    act_acc = (silver.select(*acc_cols).unionByName(late.select(*acc_cols))
               .join(off_df, list(OFFSET_KEY), "left_semi").collect())

    # --- R16: the run's bytes (oracle_avro) ---------------------------------------------------
    planted = {(b.kafka_partition, b.kafka_offset) for b in
               ((manifest.bad_data.bad_events or {}) if manifest.bad_data else {}).values()} | {
        (c.kafka_partition, c.kafka_offset) for c in manifest.bad_copy_entries}
    out["r16"] = oav.r16(manifest.wire, reader, [oav.Row(
        f"{r.kafka_topic}/{r.kafka_partition}/{r.kafka_offset}",
        None if r.raw_bytes is None else bytes(r.raw_bytes), r.raw_value, r.decode_error,
        _utc(r.ingest_us), (r.kafka_partition, r.kafka_offset) in planted) for r in run],
        {r.event_id: r.assists for r in act_acc})

    # --- R10c: every expected rejection under its expected key and reason ---------------
    expected_dlq = manifest.bad_data.dlq_events() if manifest.bad_data else []
    by_key = {r.dlq_key: r for r in act_dlq}
    by_off = {(int(r.kafka_partition), int(r.kafka_offset)): r for r in act_dlq}
    missing = wrong_reason = wrong_kind = 0
    found_by_reason: dict[str, int] = {}
    examples: list[str] = []
    for b in expected_dlq:
        key = b.dlq_key(topic)
        r = by_key.get(key)
        if r is None:
            missing += 1
            other = by_off.get((b.kafka_partition, b.kafka_offset))
            if other is not None:
                wrong_kind += 1
            examples.append(f"{key} ({b.kind}, {b.expected_code}) not in DLQ"
                            + (f"; found as {other.dlq_key}" if other is not None else ""))
        elif r.reason_code != b.expected_code:
            wrong_reason += 1
            examples.append(f"{key} ({b.kind}): reason {r.reason_code} != {b.expected_code}")
        else:
            found_by_reason[b.expected_code] = found_by_reason.get(b.expected_code, 0) + 1
    # v5 bad copies (slice 5a): bad_first -> its keyed row; valid_first -> no row.
    copies = odl.r10c_bad_copies(
        [(c.dlq_key, c.expected_reason, c.expects_dlq_row) for c in manifest.bad_copy_entries],
        {r.dlq_key: r.reason_code for r in act_dlq})
    missing += copies["missing"]
    wrong_reason += copies["wrong_reason"]
    examples += copies["examples"]
    expected_keys = {b.dlq_key(topic) for b in expected_dlq} | {
        c.dlq_key for c in manifest.bad_copy_entries}
    extra_by_reason: dict[str, int] = {}
    for r in act_dlq:
        if r.dlq_key not in expected_keys:
            extra_by_reason[r.reason_code] = extra_by_reason.get(r.reason_code, 0) + 1
    out["r10c"] = {"checkable": True, "expected": len(expected_dlq) + copies["expect_row"],
                   "missing": missing, "wrong_reason": wrong_reason, "wrong_key_kind": wrong_kind,
                   "unexpected": copies["unexpected"],
                   "found_by_reason": found_by_reason, "extra_by_reason": extra_by_reason,
                   "bad_copies": {k: copies[k] for k in ("listed", "expect_row", "expect_none",
                                                         "found", "unexpected")},
                   "examples": examples[:odl.MAX_EXAMPLES]}

    # --- R10d: expected flags == the run's S ∪ L flags ---------------------------------
    flag_events = {b.event_id: b for b in (manifest.bad_data.flag_events()
                                           if manifest.bad_data else [])}
    mismatched = null_flags = 0
    ex_d: list[str] = []
    rows_with: dict[str, set[str]] = {}
    for r in act_acc:
        if r.quality_flags is None:
            null_flags += 1
            continue
        got = tuple(r.quality_flags)
        for f in got:
            rows_with.setdefault(f, set()).add(r.event_id)
        want = (flag_events[r.event_id].expected_code,) if r.event_id in flag_events else ()
        if got != want:
            mismatched += 1
            ex_d.append(f"{r.event_id}: {list(got)} != expected {list(want)}")
    flag_found = {f: len({e for e, b in flag_events.items() if b.expected_code == f}
                         & rows_with.get(f, set())) for f in ogt.SOFT_CODES}
    flag_others = {f: len(rows_with.get(f, set()) - {e for e, b in flag_events.items()
                                                       if b.expected_code == f})
                   for f in ogt.SOFT_CODES}
    out["r10d"] = {"rows_checked": len(act_acc), "mismatched": mismatched,
                   "null_flags": null_flags, "examples": ex_d[:odl.MAX_EXAMPLES],
                   "found_by_flag": flag_found, "others_by_flag": flag_others}

    # --- R11: verify's own gates on the run's bronze rows ----------------------------------
    copies: dict[str, int] = {}
    for r in run:
        if r.event_id is not None and r.event_id.strip(" ") != "":
            copies[r.event_id] = copies.get(r.event_id, 0) + 1
    dup_ids = sorted(e for e, n in copies.items() if n > 1)
    batches = {(r.silver_query_id, int(r.silver_batch_id)) for r in [*act_dlq, *act_acc]
               if r.silver_batch_id is not None}
    ctl_by = {(r["silver_query_id"], int(r["batch_id"])): r for r in ctl_rows}
    versions = sorted({ctl_by[b]["rules_version"] for b in batches if b in ctl_by},
                      key=lambda v: (v is not None, v or 0))
    no_ctl = sorted(b for b in batches if b not in ctl_by)
    rec_by_reason: dict[str, int] = {}
    rec_by_flag: dict[str, int] = {}
    if not run:
        out["r11"] = _not_checkable("no bronze row of the run")
    elif dup_ids:
        out["r11"] = _not_checkable(f"{len(dup_ids)} ids have more than one bronze copy "
                                    f"(copies may sit in different batches): {dup_ids[:5]}")
    elif not batches:
        out["r11"] = _not_checkable("no row of the run is in the DLQ, silver or late")
    elif no_ctl:
        out["r11"] = _not_checkable(f"{len(no_ctl)} batches of the run have no control row")
    elif None in versions or len(versions) != 1:
        out["r11"] = _not_checkable(f"the run's batches recorded rules versions {versions}")
    else:
        v = int(versions[0])
        rec_dlq: dict[str, tuple] = {}
        rec_flags: dict[str, tuple[str, ...]] = {}
        for r in run:
            vd = _judged(r, reader, v)
            if vd.rejected:
                assert vd.dlq_key is not None and vd.reason_code is not None
                rec_dlq[vd.dlq_key] = (vd.reason_code, vd.reasons, v)
                rec_by_reason[vd.reason_code] = rec_by_reason.get(vd.reason_code, 0) + 1
            else:
                assert vd.event_id is not None
                rec_flags[vd.event_id] = vd.flags
                for f in vd.flags:
                    rec_by_flag[f] = rec_by_flag.get(f, 0) + 1
        act = {r.dlq_key: (r.reason_code, tuple(r.reasons or ()), r.rules_version)
               for r in act_dlq}
        # Slice 3: a row a replay resolved is judged twice: its DLQ row under v (still
        # rejected there; the DLQ is append-only) and its S ∪ L row under the resolution's
        # rules_version_used (accepted there).
        used = resolution_versions(spark, resolutions_path)
        for r in run:
            if r.event_id not in used or r.event_id in rec_flags:
                continue
            vd = _judged(r, reader, used[r.event_id], now=True)
            if vd.keyed and not vd.rejected:
                rec_flags[r.event_id] = vd.flags
        act_f = {r.event_id: (None if r.quality_flags is None else tuple(r.quality_flags))
                 for r in act_acc}
        out["r11"] = {"checkable": True, "rules_version": v, "bronze_rows": len(run),
                      "resolved_rows_rejudged": sum(1 for r in run if r.event_id in used),
                      "recomputed_rejections": len(rec_dlq),
                      "recomputed_accepted": len(rec_flags),
                      "by_reason": rec_by_reason, "by_flag": rec_by_flag,
                      "compare": odl.r11_compare(rec_dlq, act, rec_flags, act_f)}

    # --- evidence pieces 3 and 5 (e2e.smoke_bad's table) -----------------------------------
    run_rows_per_batch: dict[tuple[str, int], int] = {}
    for r in [*act_dlq, *act_acc]:
        if r.silver_batch_id is not None:
            k = (r.silver_query_id, int(r.silver_batch_id))
            run_rows_per_batch[k] = run_rows_per_batch.get(k, 0) + 1
    rows_in = sum(int(ctl_by[b]["rows_in"] or 0) for b in batches if b in ctl_by)
    reject_sum: dict[str, int] = {}
    flag_sum: dict[str, int] = {}
    for b in batches:
        if b not in ctl_by:
            continue
        for k, n in (ctl_by[b]["reject_counts"] or {}).items():
            reject_sum[k] = reject_sum.get(k, 0) + int(n)
        for k, n in (ctl_by[b]["flag_counts"] or {}).items():
            flag_sum[k] = flag_sum.get(k, 0) + int(n)
    dlq_ids = {b.event_id: b.expected_code for b in expected_dlq}
    accepted_ids = {r.event_id for r in silver.select("event_id").union(
        late.select("event_id")).join(spark.createDataFrame(
            [(e,) for e in dlq_ids] or [("",)], "event_id string"), "event_id", "left_semi")
        .collect()} if dlq_ids else set()
    in_accepted: dict[str, int] = {}
    for e in accepted_ids:
        in_accepted[dlq_ids[e]] = in_accepted.get(dlq_ids[e], 0) + 1
    flag_keys = {f"id:{e}": b for e, b in flag_events.items()} | {
        f"off:{topic}/{b.kafka_partition}/{b.kafka_offset}": b for b in flag_events.values()}
    in_dlq: dict[str, int] = {}
    for r in dlq_now.where(F.col("dlq_key").isin(list(flag_keys)) if flag_keys
                           else F.lit(False)).select("dlq_key").collect():
        code = flag_keys[r.dlq_key].expected_code
        in_dlq[code] = in_dlq.get(code, 0) + 1
    out["bad_evidence"] = {
        "run_batches": [list(b) for b in sorted(batches)],
        "control_rows_in": rows_in, "run_rows_in_batches": sum(run_rows_per_batch.values()),
        "batches_shared": rows_in != sum(run_rows_per_batch.values()),
        "control_reject_counts": reject_sum, "control_flag_counts": flag_sum,
        "dlq_expected_in_accepted": in_accepted, "flag_expected_in_dlq": in_dlq,
    }

    # --- R14: stranded valid copies (addendum A), at batch C's cut -------------------------
    p3 = [r for r in ctl_rows if r["rules_version"] is not None]
    cut = dl.get("cut")
    if not p3:
        out["r14"] = _not_checkable("no Phase 3 control row")
    elif not cut or None in cut.values():
        out["r14"] = _not_checkable(f"no complete recorded cut ({cut})")
    elif consumed_v is None or consumed_v < 0:
        out["r14"] = _not_checkable(f"bronze version consumed by silver unknown: "
                                    f"{consumed_reason}")
    else:
        d = spark.read.format("delta").option("versionAsOf", cut["dlq"]).load(dlq_path)
        res = spark.read.format("delta").option("versionAsOf", cut["resolutions"]).load(
            resolutions_path).select("dlq_key")
        d_open = (d.where(F.col("key_kind") == dlq_mod.KEY_KIND_ID)
                  .join(res, "dlq_key", "left_anti")
                  .select("event_id", F.col("rules_version").alias("_dlq_rules_version")))
        # An id already in S ∪ L is not stranded: a DLQ row beside it is R9's finding.
        accepted = silver.select("event_id").union(late.select("event_id"))
        d_open = d_open.join(accepted, "event_id", "left_anti")
        b_used = spark.read.format("delta").option("versionAsOf", consumed_v).load(bronze_path)
        found = (b_used.join(d_open, "event_id", "inner")
                 .select(*_RUN_COLS, F.unix_micros("ingest_time").alias("ingest_us"),
                         "_dlq_rules_version").collect())
        stranded: dict[str, int] = {}
        for r in found:
            vd = ogt.classify(r.raw_value, topic=r.kafka_topic,
                              partition=int(r.kafka_partition), offset=int(r.kafka_offset),
                              ingest_time=_utc(r.ingest_us),
                              rules_version=int(r["_dlq_rules_version"]))
            if vd.keyed and not vd.rejected:
                stranded[r.event_id] = stranded.get(r.event_id, 0) + 1
        counter = sum(int(r["dup_of_dlq"] or 0) + int(r["late_dup_of_dlq"] or 0) for r in p3)
        out["r14"] = {"checkable": True, "bronze_version": consumed_v,
                      "d_open_ids": d_open.count(), "copies_checked": len(found),
                      "stranded_ids": len(stranded), "stranded_copies": sum(stranded.values()),
                      "counter_dup_of_dlq": counter,
                      "examples": sorted(stranded)[:odl.MAX_EXAMPLES]}
    return out


# --- Phase 4 slice 5b: R15, a valid copy resolves the open DLQ entry (D4.5) ----------------

_R15_RES_COLS = ("dlq_key", "event_id", "resolved_by", "resolved_to", "replay_id",
                 "resolved_query_id", "resolved_batch_id")


def r15_section(spark: SparkSession, manifest: Manifest, silver: DataFrame, late: DataFrame,
                dlq_path: str, resolutions_path: str, dl: dict[str, Any]) -> dict[str, Any]:
    """R15's inputs (oracle_dlq.r15_check), read at the newest versions like R1-R3: the
    resolutions, the S ∪ L rows and the keyed DLQ keys of the run's bad-copy ids and of
    every `valid_copy` resolution."""
    if not dl.get("dlq_table_exists") or not _is_delta(spark, resolutions_path):
        return _not_checkable("no DLQ or resolutions table to look in")
    res = [r.asDict() for r in _at(spark, resolutions_path).select(*_R15_RES_COLS).collect()]
    copies = [(c.event_id, c.expects_dlq_row) for c in manifest.bad_copy_entries]
    look = {e for e, _ in copies} | {
        r["event_id"] for r in res
        if r["resolved_by"] == odl.RESOLVED_BY_VALID_COPY and r["event_id"] is not None}
    accepted: dict[str, list[tuple[str, str | None, int | None, str | None]]] = {}
    keys: set[str] = set()
    if look:
        ids = spark.createDataFrame([(e,) for e in sorted(look)], "event_id string")
        for table, df in (("silver", silver), ("late", late)):
            origin = F.col("origin") if "origin" in df.columns else F.lit(None).cast("string")
            for r in df.join(ids, "event_id", "left_semi").select(
                    "event_id", "silver_query_id", "silver_batch_id",
                    origin.alias("origin")).collect():
                accepted.setdefault(r.event_id, []).append(
                    (table, r.silver_query_id,
                     None if r.silver_batch_id is None else int(r.silver_batch_id), r.origin))
        keys = {r.dlq_key for r in _at(spark, dlq_path)
                .where(F.col("key_kind") == dlq_mod.KEY_KIND_ID)
                .join(ids.select(F.concat(F.lit("id:"), F.col("event_id")).alias("dlq_key")),
                      "dlq_key", "left_semi").select("dlq_key").collect()}
    out = odl.r15_check(copies, [e for _, e in manifest.event_pairs], accepted, keys, res)
    out.update(checkable=True, run_has_bad_copies=bool(copies), ids_looked_up=len(look))
    return out


# --- Phase 3 slice 3: replay (R12, the newest cut, D3.8) -----------------------------------

_RES_COLS = ("dlq_key", "event_id", "resolved_to", "resolved_by", "replay_id",
             "rules_version_used")
_CUT = ("silver_version", "late_version", "dlq_version", "resolutions_version")


def _is_delta(spark: SparkSession, path: str | None) -> bool:
    from delta.tables import DeltaTable

    return bool(path) and DeltaTable.isDeltaTable(spark, path)


def _at(spark: SparkSession, path: str, version: int | None = None) -> DataFrame:
    v = latest_version(spark, path) if version is None else version
    return spark.read.format("delta").option("versionAsOf", v).load(path)


def resolved_event_ids(spark: SparkSession, resolutions_path: str) -> set[str]:
    """Event ids with a resolution (newest version); empty when there is no table."""
    if not _is_delta(spark, resolutions_path):
        return set()
    return {r.event_id for r in _at(spark, resolutions_path).select("event_id")
            .where(F.col("event_id").isNotNull()).distinct().collect()}


def resolution_versions(spark: SparkSession, resolutions_path: str) -> dict[str, int]:
    """event_id -> rules_version_used of its resolution (R11 judges the row under it)."""
    if not _is_delta(spark, resolutions_path):
        return {}
    return {r.event_id: int(r.rules_version_used) for r in _at(spark, resolutions_path)
            .where(F.col("event_id").isNotNull() & F.col("rules_version_used").isNotNull()
                   & (F.col("resolved_by") != "duplicate"))     # nothing was written for it
            .select("event_id", "rules_version_used").collect()}


def completed_replay_cuts(spark: SparkSession, replays_path: str | None
                          ) -> list[tuple[str, dict[str, int]]]:
    """(replay_id, after cut) of every completed replay with a complete cut."""
    if not _is_delta(spark, replays_path):
        return []
    assert replays_path is not None
    rows = _at(spark, replays_path).where(F.col("phase") == "completed").collect()
    out = []
    for r in rows:
        if all(r[c] is not None for c in _CUT):
            out.append((r.replay_id, {k: int(r[f"{k}_version"]) for k in orp.CUT_KEYS}))
    return sorted(out, key=lambda x: tuple(x[1].values()))


def _d_open(spark: SparkSession, dlq_path: str, res_path: str, dlq_v: int,
            res_v: int | None) -> DataFrame:
    d = _at(spark, dlq_path, dlq_v).where((F.col("key_kind") == dlq_mod.KEY_KIND_ID)
                                          | (F.col("reason_code") == oav.UNKNOWN))
    if res_v is None:
        return d
    return d.join(_at(spark, res_path, res_v).select("dlq_key"), "dlq_key", "left_anti")


def _by_reason(df: DataFrame) -> dict[str, int]:
    return {r.reason_code: int(r["n"]) for r in df.groupBy("reason_code").agg(
        F.count(F.lit(1)).alias("n")).collect()}


def _commit_meta(path: str, lo: int, hi: int) -> list[tuple[int, str | None]]:
    """(version, commitInfo.userMetadata) of the commits in (lo, hi]."""
    out = []
    for v in range(lo + 1, hi + 1):
        infos = [a["commitInfo"] for a in delta_log.read_commit(path, v) if "commitInfo" in a]
        out.append((v, infos[0].get("userMetadata") if infos else None))
    return out


def _accepted(df: DataFrame, table: str, ids: set[str]) -> list[orp.Accepted]:
    has = set(df.columns)
    origin = F.col("origin") if "origin" in has else F.lit(None).cast("string")
    rid = F.col("replay_id") if "replay_id" in has else F.lit(None).cast("string")
    wm = (F.unix_micros("watermark_used") if "watermark_used" in has
          else F.lit(None).cast("long"))
    flags = (F.col("quality_flags") if "quality_flags" in has
             else F.lit(None).cast("array<string>"))
    cond = origin.isNotNull() | rid.isNotNull()
    if ids:
        cond = cond | F.col("event_id").isin(sorted(ids))
    rows = df.where(cond).select("event_id", origin.alias("o"), rid.alias("r"),
                                 "silver_query_id", "silver_batch_id", wm.alias("wm"),
                                 flags.alias("f")).collect()
    return [orp.Accepted(r.event_id, table, r.o, r.r, r.silver_query_id,
                         None if r.silver_batch_id is None else int(r.silver_batch_id),
                         r.wm if table == "late" else None,
                         None if r.f is None else tuple(r.f)) for r in rows]


def _first_line(exc: BaseException) -> str:
    text = str(exc).strip()
    return f"{type(exc).__name__}: {text.splitlines()[0][:300]}" if text else type(exc).__name__


def replay_section(spark: SparkSession, silver: DataFrame, late: DataFrame,
                   control_path: str, dlq_path: str, resolutions_path: str,
                   replays_path: str, silver_path: str, late_path: str,
                   r12_scope: dict[str, Any] | None = None,
                   reader: oav.Reader | None = None) -> dict[str, Any]:
    """R12's inputs (oracle_replay.r12). Read-only. R12a, c, d, e, f, i are lake-wide;
    R12b, g, h read each replay's cuts by time travel, for the replays in scope only.
    A replay whose cut does not read (files or log gone) is listed in `unreadable_cuts`:
    its R12b, g, h are not checkable, and verify's result is NOT CHECKABLE (D3.11)."""
    t0 = time.monotonic()
    has_res = _is_delta(spark, resolutions_path)
    res = ([r.asDict() for r in _at(spark, resolutions_path).select(*_RES_COLS).collect()]
           if has_res else [])
    res_ids = {r["event_id"] for r in res if r["event_id"] is not None}
    accepted = _accepted(silver, "silver", res_ids) + _accepted(late, "late", res_ids)
    has_replays = _is_delta(spark, replays_path)
    if not has_replays:
        moved = [a for a in accepted if a.origin is not None or a.replay_id is not None]
        by_replay = [r for r in res if r["resolved_by"] == "replay"]
        if not moved and not by_replay:
            return {"checkable": False, "reason": f"no replays table at {replays_path} "
                    "(no replay has run)"}
    audit = ([r.asDict() for r in _at(spark, replays_path).collect()] if has_replays else [])
    ctl = _at(spark, control_path)
    cols = set(ctl.columns)
    wm = F.unix_micros("watermark_used") if "watermark_used" in cols else F.lit(None)
    ctl_rows = ctl.select("silver_query_id", "batch_id", wm.alias("wm"),
                          *[F.col(c) if c in cols else F.lit(None).alias(c) for c in _CUT]
                          ).collect()
    control_wm = {(r.silver_query_id, int(r.batch_id)): r.wm for r in ctl_rows}
    control_cuts = [(f"control {r.silver_query_id}/{r.batch_id}",
                     tuple(int(r[c]) for c in _CUT)) for r in ctl_rows
                    if all(r[c] is not None for c in _CUT)]
    phases: dict[str, dict[str, Any]] = {}
    for r in audit:
        phases.setdefault(r["replay_id"], {}).setdefault(r["phase"], r)
    complete = {rid: ph for rid, ph in phases.items()
                if ph.get("started") is not None and ph.get("completed") is not None
                and not any(ph["started"][c] is None or ph["completed"][c] is None
                            for c in _CUT)}                # else R12a / R12h report it
    completed = sorted(((rid, tuple(int(ph["completed"][c]) for c in _CUT))
                        for rid, ph in complete.items()), key=lambda x: x[1])
    sc = r12_scope or {"mode": "all"}
    scope = orp.scope_replays(completed, sc["mode"], sc.get("replay_id"), sc.get("state"))
    if sc.get("state_note") and scope.get("note") and sc["mode"] == "default":
        scope["note"] = f"{scope['note']} ({sc['state_note']})"
    if scope["error"]:
        return {"checkable": False, "reason": scope["error"], "scope": scope}
    # R12d, lake-wide: every replay resolution's DLQ row as it is now (append-only).
    keys = sorted({r["dlq_key"] for r in res if r["replay_id"] is not None})
    dlq_rows: dict[str, orp.DlqRow] = {}
    reader = reader or oav.Reader({})

    def read_now(e: Any) -> tuple[str | None, int | None, str | None, str | None]:
        """(event id, time, text, error) of a DLQ row; from its bytes if its number was unknown."""
        if e.reason_code != oav.UNKNOWN:
            return e.event_id, e.et, e.raw_value, None
        got = reader.read(e.raw_bytes)
        p = ogt.parse(got.text, got.error)
        return p.fields["event_id"], (None if p.event_time is None else int(
            (p.event_time - EPOCH_UTC) / timedelta(microseconds=1))), got.text, got.error

    def dlq_cols(df: DataFrame) -> list[Any]:
        return ["dlq_key", "event_id", "reason_code", "raw_value", "silver_query_id",
                "silver_batch_id", F.unix_micros("event_time").alias("et"),
                F.unix_micros("watermark_used").alias("wm"),
                F.col("raw_bytes") if "raw_bytes" in df.columns
                else F.lit(None).cast("binary").alias("raw_bytes")]
    if keys and _is_delta(spark, dlq_path):
        d_now = _at(spark, dlq_path)
        for e in d_now.where(F.col("dlq_key").isin(keys)).select(*dlq_cols(d_now)).collect():
            eid, et, _, _ = read_now(e)
            dlq_rows[e.dlq_key] = orp.DlqRow(
                e.dlq_key, e.silver_query_id,
                None if e.silver_batch_id is None else int(e.silver_batch_id), et, e.wm, eid,
                e.reason_code)
    t_heavy = time.monotonic()
    inputs: list[orp.ReplayInputs] = []
    unreadable: list[dict[str, str]] = []      # R12b, g, h not checkable for these
    for rid in scope["in_scope"]:
        try:
            st, co = complete[rid]["started"], complete[rid]["completed"]
            sel = json.loads(st["selection"] or "{}")
            target = int(st["target_rules_version"])
            before = _d_open(spark, dlq_path, resolutions_path, int(st["dlq_version"]),
                             int(st["resolutions_version"]))
            after = _d_open(spark, dlq_path, resolutions_path, int(co["dlq_version"]),
                            int(co["resolutions_version"]))
            below = int(sel.get("rules_version_below", target))
            chosen = before.where(F.col("reason_code").isin(*sel.get("reasons", [])) & (
                (F.col("rules_version") < below) | ((F.col("reason_code") == oav.UNKNOWN)
                                                    & (F.col("rules_version") == below))))
            entries, reason_of = [], {}
            for e in chosen.select(*dlq_cols(before), "kafka_topic", "kafka_partition",
                                   "kafka_offset",
                                   F.unix_micros("bronze_ingest_time").alias("ing")).collect():
                eid, et, text, error = read_now(e)
                vd = ogt.classify(text, topic=e.kafka_topic,
                                  partition=int(e.kafka_partition), offset=int(e.kafka_offset),
                                  ingest_time=_utc(e.ing), rules_version=target,
                                  decode_error=error)
                entries.append(orp.Entry(
                    e.dlq_key, eid, e.silver_query_id,
                    None if e.silver_batch_id is None else int(e.silver_batch_id), et, e.wm,
                    vd.keyed and not vd.rejected, tuple(vd.flags)))
                reason_of[e.dlq_key] = e.reason_code
            meta = {name: _commit_meta(path, int(st[f"{key}_version"]), int(co[f"{key}_version"]))
                    for name, path, key in (("silver", silver_path, "silver"),
                                            ("late", late_path, "late"),
                                            ("resolutions", resolutions_path, "resolutions"))}
            inputs.append(orp.ReplayInputs(
                rid, st, co, entries,
                _at(spark, silver_path, int(st["silver_version"])).count(),
                _at(spark, silver_path, int(co["silver_version"])).count(),
                _at(spark, late_path, int(st["late_version"])).count(),
                _at(spark, late_path, int(co["late_version"])).count(),
                _by_reason(before), _by_reason(after), meta, reason_of))
        except Exception as exc:  # noqa: BLE001 (a cut that does not read: reported)
            unreadable.append({"replay_id": rid, "error": _first_line(exc)})

    t_end = time.monotonic()
    out = orp.r12(audit, res, accepted, control_wm, inputs, control_cuts, dlq_rows, scope,
                  unreadable)
    out["seconds"] = {"total": round(time.monotonic() - t0, 1),
                      "heavy_b_g_h": round(t_end - t_heavy, 1)}
    return out


def r12_scope_from_args(args: argparse.Namespace) -> dict[str, Any]:
    """The CLI's R12 scope: --all-replays, --replay-id X, or the state file (default)."""
    if args.all_replays:
        return {"mode": "all"}
    if args.replay_id:
        return {"mode": "replay-id", "replay_id": args.replay_id}
    state, note = r12_state.read(args.r12_state)
    return {"mode": "default", "state": state, "state_note": note}


# --- oracle R4-R6 (slice 5) --------------------------------------------------------


def _job_key() -> Column:
    """The silver job's key check (streaming/silver.py key_ok, amended by C3: a blank
    event_id is no key), written again here."""
    return (F.coalesce(F.col("parse_ok"), F.lit(False)) & F.col("event_id").isNotNull()
            & (F.trim(F.col("event_id")) != F.lit("")) & F.col("event_time").isNotNull())


FUTURE_TOLERANCE_US = 300 * 1_000_000      # S1 / D1.13, written again (not imported)


def _clamped_us(keyed: Column) -> Column:
    """The job's clamp (streaming/silver.py clamped_event_time), written again here:
    least(event_time, kafka_timestamp) for keyed rows WITH a Kafka time, else NULL.
    least() skips NULLs, so without the explicit check a row with no Kafka time
    would count unclamped; the job never counts it. D3.7: a row whose event_time is
    more than 5 min after its ingest_time (the S1 condition) never counts either."""
    kts = F.col("kafka_timestamp")
    future = F.coalesce(F.unix_micros(F.col("event_time"))
                        > F.unix_micros(F.col("ingest_time")) + F.lit(FUTURE_TOLERANCE_US),
                        F.lit(False))
    return F.when(keyed & kts.isNotNull() & ~future,
                  F.unix_micros(F.least(F.col("event_time"), kts)))


def _count(cond: Column) -> Column:
    return F.coalesce(F.sum(F.when(cond, 1).otherwise(0)), F.lit(0))


def _median(values: list[int]) -> int | None:
    v = sorted(values)
    return v[len(v) // 2] if v else None


def _with_ctl(df: DataFrame, ctl: DataFrame) -> DataFrame:
    return df.join(ctl, (df.silver_query_id == ctl.ctl_q) & (df.silver_batch_id == ctl.ctl_b),
                   "left")


def _r6_tables(silver: DataFrame, late: DataFrame, control: DataFrame, healed: DataFrame
               ) -> dict[str, Any]:
    """R6a, R6b, R6d over the WHOLE silver and late tables (every query id). `healed`: ids whose
    time no batch could read (D5.4), left out of R6d."""
    ctl = control.select(F.col("silver_query_id").alias("ctl_q"),
                         F.col("batch_id").alias("ctl_b"),
                         F.col("watermark_delay_s").alias("ctl_w"),
                         F.col("watermark_used").alias("ctl_wm"),
                         F.unix_micros("batch_max_clamped_event_time").alias("ctl_max_us"))
    lj = _with_ctl(late, ctl)
    no_ctl = F.col("ctl_w").isNull()                      # no control row, or pre-slice-4
    ahead = F.col("watermark_used").isNull() | (F.col("event_time") > F.col("watermark_used"))
    wm_diff = ~F.col("watermark_used").eqNullSafe(F.col("ctl_wm"))
    a = lj.agg(F.count("*").alias("rows"), _count(no_ctl).alias("no_ctl"),
               _count(ahead).alias("ahead"), _count(wm_diff).alias("wm_diff"),
               _count(no_ctl | ahead | wm_diff).alias("bad")).first()
    sj = _with_ctl(silver, ctl)
    s4 = F.col("ctl_w").isNotNull()
    behind = s4 & F.col("ctl_wm").isNotNull() & (F.col("event_time") <= F.col("ctl_wm"))
    b = sj.agg(_count(s4).alias("checked"),
               _count(F.col("ctl_b").isNotNull() & ~s4).alias("pre"),
               _count(F.col("ctl_b").isNull()).alias("no_ctl"),
               _count(behind).alias("bad")).first()
    b_ex = [r.event_id for r in sj.where(behind).select("event_id").limit(orc.MAX_EXAMPLES)
            .collect()]
    keyed = F.col("event_id").isNotNull() & F.col("event_time").isNotNull()
    cols = ["silver_query_id", "silver_batch_id", "event_id", "event_time", "kafka_timestamp",
            F.col("bronze_ingest_time").alias("ingest_time")]       # D3.7 rule needs it
    inserted = (silver.select(*cols).unionByName(late.select(*cols))
                .join(healed, "event_id", "left_anti")
                .withColumn("c_us", _clamped_us(keyed))
                .groupBy("silver_query_id", "silver_batch_id").agg(F.max("c_us").alias("rows_max")))
    dj = _with_ctl(inserted, ctl).where(F.col("ctl_w").isNotNull())
    low = F.col("rows_max").isNotNull() & (F.col("ctl_max_us").isNull()
                                           | (F.col("ctl_max_us") < F.col("rows_max")))
    d = dj.agg(F.count("*").alias("checked"), _count(low).alias("bad")).first()
    d_ex = [{"query_id": r.silver_query_id, "batch_id": r.silver_batch_id,
             "recorded_us": r.ctl_max_us, "rows_max_us": r.rows_max}
            for r in dj.where(low).limit(orc.MAX_EXAMPLES).collect()]
    return {
        "r6a": {"late_rows": int(a["rows"]), "violations": int(a["bad"]),
                "detail": {"without_slice4_control_row": int(a["no_ctl"]),
                           "event_time_after_wm": int(a["ahead"]),
                           "wm_differs_from_control": int(a["wm_diff"])}},
        "r6b": {"silver_rows_checked": int(b["checked"]), "violations": int(b["bad"]),
                "examples": b_ex, "rows_of_pre_slice4_batches": int(b["pre"]),
                "rows_without_control_row": int(b["no_ctl"])},
        "r6d": {"batches_checked": int(d["checked"]), "violations": int(d["bad"]),
                "examples": d_ex},
    }


def oracle_section(spark: SparkSession, manifest: Manifest, expected: DataFrame,
                   silver: DataFrame, late: DataFrame, bronze: DataFrame,
                   control: DataFrame, healed: DataFrame) -> dict[str, Any]:
    """R4-R6, their three gates (W check, labels, isolation) and the timing evidence
    (report only). Read-only."""
    run_cols = [F.col("event_id"), F.col("silver_query_id"), F.col("silver_batch_id"),
                F.unix_micros("event_time").alias("t_us"),
                F.unix_micros("kafka_timestamp").alias("k_us")]
    s_rows = {r.event_id: r for r in silver.join(expected, "event_id").select(*run_cols)
              .collect()}
    l_rows = {r.event_id: r for r in late.join(expected, "event_id").select(*run_cols)
              .collect()}
    ctl_rows = control.select(
        "silver_query_id", "batch_id", "in_initial_snapshot", "watermark_delay_s",
        F.unix_micros("watermark_used").alias("wm_us"),
        F.unix_micros("batch_max_clamped_event_time").alias("max_us"),
        F.unix_micros("processed_at").alias("at_us"), "rows_in", "late_rows",
        "late_inserted_this_attempt", "ontime_rows", "inserted_this_attempt").collect()
    ctl = {(r.silver_query_id, int(r.batch_id)): orc.ControlRow(
        r.silver_query_id, int(r.batch_id), r.in_initial_snapshot,
        None if r.watermark_delay_s is None else int(r.watermark_delay_s), r.wm_us, r.max_us)
        for r in ctl_rows}
    raw = {(r.silver_query_id, int(r.batch_id)): r for r in ctl_rows}
    run_rows = list(s_rows.values()) + list(l_rows.values())
    run_batches = {(r.silver_query_id, int(r.silver_batch_id)) for r in run_rows}

    w = orc.w_gate(manifest, run_batches, ctl)
    flag = expected.select("event_id", F.lit(True).alias("_run"))
    bj = bronze.join(F.broadcast(flag), "event_id", "left")
    keyed = _job_key()
    iso_row = bj.agg(
        F.min(F.when(F.col("_run") & keyed, F.unix_micros("event_time"))).alias("min_t"),
        F.max(F.when(F.col("_run"), _clamped_us(keyed))).alias("own_max"),       # labels (b)
        F.max(F.when(F.col("_run").isNull(), _clamped_us(keyed))).alias("foreign_max"),
    ).first()
    min_t = iso_row["min_t"]
    may_drop = {e for e, x in (manifest.late_events or {}).items() if x.expected == "may_drop"}
    keep = [orc.KeepRow(r.event_id, (r.silver_query_id, int(r.silver_batch_id)), r.t_us,
                        r.k_us) for r in run_rows if r.event_id not in may_drop]
    labels = orc.labels_gate(w.get("w_s"), run_batches, min_t, iso_row["own_max"], keep,
                             {k: r.at_us for k, r in raw.items()})
    iso = orc.isolation_gate(w.get("w_s"), min_t, iso_row["foreign_max"])
    s_ids, l_ids = set(s_rows), set(l_rows)
    out: dict[str, Any] = {
        "w_check": w, "labels": labels, "isolation": iso,
        "late_counts": manifest.late_counts, "pace": manifest.pacing.mode
        if manifest.pacing else None,
        "bands": orc.band_counts(manifest, s_ids, l_ids),
        # the counts whenever the W check holds; judged only when every gate holds
        "r4_r5": orc.r4_r5(manifest, s_ids, l_ids) if w["checkable"] else None,
        "r6": {**_r6_tables(silver, late, control, healed), "r6c": orc.r6c(ctl.values())},
    }
    out["verdicts"] = orc.verdicts(out, isolation_decides_under_c=ISOLATION_DECIDES_UNDER_C)

    # --- timing evidence: reported, never judged (plan S3, S6) -----------------------
    def wm_of(r: Any) -> int | None:
        c = ctl.get((r.silver_query_id, int(r.silver_batch_id)))
        return c.wm_us if c else None

    g = [(raw[k].at_us - r.k_us) // 1000 for r in run_rows
         if (k := (r.silver_query_id, int(r.silver_batch_id))) in raw
         and raw[k].at_us is not None and r.k_us is not None]
    late_ev = manifest.late_events or {}
    very, slight = [], []
    for e, x in sorted(late_ev.items(), key=lambda kv: kv[1].delay_ms):
        r = l_rows.get(e) or s_rows.get(e)
        if r is None:
            continue
        wm = wm_of(r)
        ahead_ms = None if wm is None else (r.t_us - wm) // 1000
        if x.band == "very":
            very.append({"event_id": e, "delay_ms": x.delay_ms, "stream_lag_ms": x.stream_lag_ms,
                         "batch_id": int(r.silver_batch_id), "wm_us": wm,
                         "event_time_minus_wm_ms": ahead_ms, "routed": e in l_ids})
        else:
            slight.append(ahead_ms)
    per_batch = []
    for k in sorted(run_batches, key=lambda k: (k[0], k[1])):
        c = raw.get(k)
        per_batch.append({
            "query_id": k[0], "batch_id": k[1],
            "run_silver": sum(1 for r in s_rows.values()
                              if (r.silver_query_id, int(r.silver_batch_id)) == k),
            "run_late": sum(1 for r in l_rows.values()
                            if (r.silver_query_id, int(r.silver_batch_id)) == k),
            **({"processed_at_us": c.at_us, "wm_us": c.wm_us, "rows_in": c.rows_in,
                "late_rows": c.late_rows, "late_inserted_this_attempt":
                c.late_inserted_this_attempt, "ontime_rows": c.ontime_rows,
                "inserted_this_attempt": c.inserted_this_attempt} if c else {})})
    prior = None
    if run_batches:
        q0, b0 = min(run_batches, key=lambda k: k[1])
        maxima = [c.max_us for c in ctl.values()
                  if c.query_id == q0 and c.batch_id < b0 and c.max_us is not None]
        prior = {"query_id": q0, "first_run_batch": b0,
                 "max_m_k_before_us": max(maxima) if maxima else None,
                 "gap_to_min_t_ms": (min_t - max(maxima)) // 1000
                 if maxima and min_t is not None else None}
    finite = [x for x in slight if x is not None]
    out["timing"] = {
        "g_ms": {"rows": len(g), "median": _median(g), "max": max(g) if g else None},
        "very_events": very,
        "slight_margin_ms": min(finite) if finite else None,
        "slight_with_wm_null": len(slight) - len(finite),
        "run_batches": per_batch,
        "control_before_run": prior,
    }
    return out


def evaluate_silver(rep: dict[str, Any]) -> tuple[bool, list[str]]:
    """(failed, notes) for the silver section."""
    if rep.get("table_missing"):
        return True, [f"silver table {rep['table_path']} does not exist"]
    if rep.get("late_table_missing"):
        return True, [f"late table {rep['late_path']} does not exist"]
    notes: list[str] = []
    failed = False
    rep.setdefault("dlq_ids_in_accepted", 0)
    for key, text in (
        ("missing_ids", "R2: event ids of the run are in neither silver nor late"),
        ("dlq_ids_in_accepted", "R2: event ids the manifest expects in the DLQ are in silver "
                                "or late (v4, C7)"),
        ("in_both_ids", "R1: event ids of the run are in both silver and late"),
        ("ids_in_both_tables", "R1: event ids are in both the silver and the late table"),
        ("duplicate_rows", "R3: extra silver/late rows for the run's ids"),
        ("duplicate_event_ids", "R3: extra rows share an event_id in silver"),
        ("late_duplicate_event_ids", "R3: extra rows share an event_id in late"),
        ("null_key_rows", "R7: silver/late rows with a NULL event_id or event_time"),
        ("ids_not_in_bronze", "silver/late event_ids that bronze does not have"),
    ):
        if rep[key] > 0:
            failed = True
            notes.append(f"{rep[key]} {text}")
    if "oracle" in rep:
        v = orc.verdicts(rep["oracle"], isolation_decides_under_c=ISOLATION_DECIDES_UNDER_C)
        failed = failed or "FAIL" in v.values()
        notes += orc.failure_notes(rep["oracle"], v)
    if "dlq" in rep:
        d_failed, d_notes = evaluate_dlq(rep["dlq"])
        failed = failed or d_failed
        notes += d_notes
    cons = rep["consistency"]
    if not cons["checkable"]:
        notes.append(f"consistency not checkable: {cons['reason']}")
        return failed, notes
    if cons["dlq_keyless_rows_upto_batch"] != cons["control_keyless_rows_phase3"]:
        failed = True
        notes.append(f"DLQ keyless rows {cons['dlq_keyless_rows_upto_batch']} != sum "
                     f"keyless_rows {cons['control_keyless_rows_phase3']} of Phase 3 batches")
    if cons["control_excluded_total"] != cons["bronze_keyless_rows"]:
        failed = True
        notes.append(f"R7: control excluded_total {cons['control_excluded_total']} != bronze "
                     f"keyless rows {cons['bronze_keyless_rows']}")
    c = cons["batch"]
    if (cons["control_rows"], cons["control_distinct_batches"],
            cons["control_batch_range"]) != (c + 1, c + 1, [0, c]):
        failed = True
        notes.append(f"control rows of query {cons['query_id']}: {cons['control_rows']} rows, "
                     f"batches {cons['control_batch_range']}; expected one per batch 0..{c}")
    if not cons["rows_checkable"]:
        notes.append(f"silver rows vs bronze ids not checkable: copies up to "
                     f"{cons['max_copy_spread_days']} days apart > horizon "
                     f"{cons['horizon_days']} (both copies are kept by design)")
    elif (cons["silver_rows_upto_batch"] + cons["late_rows_upto_batch"]
          + cons["dlq_open_keyed_rows_upto_batch"] != cons["bronze_keyed_distinct_ids"]):
        failed = True
        notes.append(f"silver rows {cons['silver_rows_upto_batch']} + late rows "
                     f"{cons['late_rows_upto_batch']} + D_open keyed rows "
                     f"{cons['dlq_open_keyed_rows_upto_batch']} != distinct keyed bronze ids "
                     f"{cons['bronze_keyed_distinct_ids']} (bronze versions < "
                     f"{cons['bronze_versions_consumed_below']})")
    return failed, notes


def evaluate_dlq(dl: dict[str, Any]) -> tuple[bool, list[str]]:
    """(failed, notes) for the Phase 3 DLQ part; also stores dl["verdicts"]."""
    notes: list[str] = []
    r8 = dl["r8"]
    if r8["batches_checked"] == 0:
        v8 = "not checkable: no Phase 3 control row"
    else:
        v8 = "FAIL" if r8["violations"] > 0 else "PASS"
    if v8 == "FAIL":
        notes.append(f"R8: {r8['violations']} Phase 3 control rows whose equations do not "
                     f"add up: {r8['examples']}")
    if dl.get("phase3_batches", 0) > 0:
        v9, n9 = odl.r9_verdict(dl["r9"])
        notes += n9
        if not dl.get("dlq_table_exists"):
            v9 = "FAIL"
            notes.append(f"R9: {dl['r9'].get('reason')} after Phase 3 batches ran")
    else:
        v9 = "not checkable: no Phase 3 control row"
    if "r10" in dl:
        v10, n10 = odl.r10_verdicts(dl["r10"])
        notes += n10
    else:
        reason = "not checkable: no DLQ table to look in"
        v10 = {"R10a": reason, "R10b": reason}
    extra: dict[str, str] = {}
    for rule, key, fn in (("R10c", "r10c", odl.r10c_verdict), ("R10d", "r10d", odl.r10d_verdict),
                          ("R11", "r11", odl.r11_verdict), ("R14", "r14", odl.r14_verdict),
                          ("R12", "r12", orp.r12_verdict), ("R15", "r15", odl.r15_verdict),
                          ("R16", "r16", oav.r16_verdict)):
        if key in dl:
            extra[rule], n = fn(dl[key])
            notes += n
        else:
            extra[rule] = "not checkable: not computed"
    dl["verdicts"] = {"R8": v8, "R9": v9, **v10, **extra}
    return "FAIL" in (v8, v9, *v10.values(), *extra.values()), notes


# --- Phase 3 slice 4: R13, gold recomputed on its own (D3.9) --------------------------------

GOLD_INPUT = ("event_id", "event_type", "event_time", "match_id", "match_seq",
              "patch_version", "region", "champion_id", "team", "winning_team", "duration_s",
              "quality_flags", "origin")


def _gold_paths(gold_path: str) -> dict[str, str]:
    return {"match_results": f"{gold_path}/match_results",
            "champion_patch_stats": f"{gold_path}/champion_patch_stats",
            "runs": f"{gold_path}/_runs"}


def _txns_by_version(path: str) -> dict[int, list[tuple[str, int]]]:
    out: dict[int, list[tuple[str, int]]] = {}
    if delta_log.current_version(path) is None:
        return out
    for t in delta_log.txn_actions(delta_log.read_commits(Path(path))):
        out.setdefault(int(t["delta_version"]), []).append((str(t["appId"]),
                                                            int(t["version"])))
    return out


def recorded_cuts(spark: SparkSession, control_path: str, replays_path: str | None
                  ) -> list[tuple[str, tuple[int, ...]]]:
    """Every Phase 3 control row's cut and every completed replay's (verify's reading)."""
    out: list[tuple[str, tuple[int, ...]]] = []
    if _is_delta(spark, control_path):
        ctl = _at(spark, control_path)
        if all(c in ctl.columns for c in ("rules_version", *_CUT)):
            for r in ctl.where(F.col("rules_version").isNotNull()).select(
                    "silver_query_id", "batch_id", *_CUT).collect():
                if all(r[c] is not None for c in _CUT):
                    out.append((f"control {r.silver_query_id}/{r.batch_id}",
                                tuple(int(r[c]) for c in _CUT)))
    for rid, cut in completed_replay_cuts(spark, replays_path):
        out.append((f"replay {rid}", tuple(cut[k] for k in orp.CUT_KEYS)))
    return out


def _plain(row: Any) -> dict[str, Any]:
    return {k: (list(v) if isinstance(v, list | tuple) else
                {a: b for a, b in v.items()} if isinstance(v, dict) else v)
            for k, v in row.asDict().items()}


def gold_section(spark: SparkSession, silver_path: str, late_path: str, control_path: str,
                 replays_path: str | None, gold_path: str) -> dict[str, Any]:
    """R13 for the newest completed gold run (module docstring)."""
    allow_recorded_cut_reads(spark)          # reads recorded cuts (D3.11 D1 A / D2 B)
    t0 = time.monotonic()                   # r13_seconds: reads + oracle recompute + checks
    gp = _gold_paths(gold_path)
    out: dict[str, Any] = {"gold_path": gold_path}
    if not _is_delta(spark, gp["runs"]):
        out["r13"] = {"checkable": False, "reason": f"no gold runs table {gp['runs']}"}
        return out
    runs = [_plain(r) for r in _at(spark, gp["runs"]).collect()]
    scratch = ogd.Part()
    by_run, _ = ogd.audit_runs(runs, scratch)
    rid = ogd.newest_completed(by_run)
    cuts = recorded_cuts(spark, control_path, replays_path)
    txns = {t: _txns_by_version(gp[t]) for t in ogd.TABLES}
    latest = {t: delta_log.current_version(gp[t]) for t in ogd.TABLES}
    matches = stats = expected = None
    if rid is not None:
        done = by_run[rid]["completed"]
        try:
            matches = [_plain(r) for r in _at(spark, gp["match_results"],
                                              int(done["match_results_version"])).collect()]
            stats = [_plain(r) for r in _at(spark, gp["champion_patch_stats"],
                                            int(done["champion_patch_stats_version"])
                                            ).collect()]
            sv, lv = int(done["silver_version"]), int(done["late_version"])
            rows = [_plain(r) for r in
                    _at(spark, silver_path, sv).select(*GOLD_INPUT)
                    .withColumn("source", F.lit("silver"))
                    .unionByName(_at(spark, late_path, lv).select(*GOLD_INPUT)
                                 .withColumn("source", F.lit("late"))).collect()]
            expected = ogd.compute(rows)
        except Exception as exc:  # noqa: BLE001 (a version VACUUM removed, a bad number)
            out["read_error"] = f"{type(exc).__name__}: {str(exc).splitlines()[0][:300]}"
            matches = stats = expected = None
    out["r13"] = ogd.r13(ogd.GoldInputs(runs, cuts, matches, stats, expected, txns, latest))
    out["r13_seconds"] = round(time.monotonic() - t0, 2)
    if cuts and out["r13"].get("checkable"):
        newest = max(c for _, c in cuts)
        got = tuple(out["r13"]["cut"][k] for k in ogd.CUT_KEYS)
        out["behind_newest_cut"] = dict(zip(ogd.CUT_KEYS, (a - b for a, b in
                                                           zip(newest, got, strict=True)),
                                            strict=True))
    return out


def evaluate_gold(g: dict[str, Any]) -> tuple[str, list[str]]:
    """(R13 verdict, notes); also stores g["verdicts"]."""
    verdict, notes = ogd.r13_verdict(g["r13"])
    g["verdicts"] = {"R13": verdict}
    return verdict, notes


def _versions(text: str) -> list[int]:
    try:
        out = [int(v) for v in text.split(",") if v.strip()]
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected V0,V1 (integers), got {text!r}") from None
    if not out or any(v < 0 for v in out):
        raise argparse.ArgumentTypeError(f"expected non-negative versions, got {text!r}")
    return out


def main(argv: list[str] | None = None) -> int:
    """CLI entry point."""
    p = argparse.ArgumentParser(description="Verify bronze/silver Delta against a manifest")
    p.add_argument("--manifest", required=True, type=Path)
    p.add_argument("--layer", choices=LAYERS, default="all")
    p.add_argument("--table-path", default=DEFAULT_TABLE, help="bronze table")
    p.add_argument("--silver-path", default=DEFAULT_SILVER)
    p.add_argument("--control-path", default=DEFAULT_CONTROL)
    p.add_argument("--late-path", default=DEFAULT_LATE)
    p.add_argument("--silver-checkpoint", default=DEFAULT_SILVER_CHECKPOINT)
    p.add_argument("--bronze-checkpoint", default=DEFAULT_BRONZE_CHECKPOINT,
                   help="its _schemas.json says which schema a number means")
    p.add_argument("--dlq-path", default=DEFAULT_DLQ)
    p.add_argument("--resolutions-path", default=DEFAULT_RESOLUTIONS)
    p.add_argument("--replays-path", default=DEFAULT_REPLAYS)
    p.add_argument("--gold-path", default=DEFAULT_GOLD)
    p.add_argument("--gold", action="store_true",
                   help="with --layer all: also R13 (gold); --layer gold runs R13 only")
    scope = p.add_mutually_exclusive_group()
    scope.add_argument("--all-replays", action="store_true",
                       help="R12b, g, h for every replay (a full audit)")
    scope.add_argument("--replay-id", default=None, help="R12b, g, h for this replay only")
    p.add_argument("--r12-state", default=DEFAULT_R12_STATE,
                   help="the last verified replay (read only; the default scope)")
    p.add_argument("--dedupe-horizon-days", type=int,
                   default=int(os.environ.get("DEDUPE_HORIZON_DAYS", "7")))
    p.add_argument("--fail-on-duplicates", action="store_true")
    p.add_argument("--versions", type=_versions, default=None,
                   help="also report row counts at these Delta versions, e.g. 12,15")
    args = p.parse_args(argv)

    setup_logging("INFO", component="verify_manifest")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    try:
        m = load_manifest(args.manifest)  # fail fast, before starting a JVM
    except (ManifestError, OSError) as exc:
        log.error("unusable manifest", extra={"fields": {"error": str(exc)}})
        return 2
    if m.bad_list_missing:
        why = [x for x in ((m.bad_data.bad_events_omitted_reason if m.bad_data else None),
                           (m.bad_copies.copies_omitted_reason if m.bad_copies else None)) if x]
        log.error("unusable manifest", extra={"fields": {"error": (
            f"{args.manifest}: bad events or bad copies were sent but their list was left "
            f"out ({', '.join(why)}); bronze R1, R2, R10 and R11 need it")}})
        return 2
    from streaming.spark_session import build_spark

    heap = os.environ.get("SPARK_DRIVER_MEMORY") or "1g"
    spark = build_spark("verify_manifest", "local[2]", heap, shuffle_partitions=4,
                        extra={"spark.ui.enabled": "false"})
    spark.sparkContext.setLogLevel("ERROR")
    report: dict[str, Any] = {}
    silver: dict[str, Any] | None = None
    gold: dict[str, Any] | None = None
    try:
        if args.layer in ("silver", "all"):  # silver first: bronze is read after it
            silver = verify_silver(spark, args.manifest, args.silver_path, args.late_path,
                                   args.control_path, args.silver_checkpoint, args.table_path,
                                   args.dedupe_horizon_days, args.dlq_path,
                                   args.resolutions_path, args.replays_path,
                                   r12_scope_from_args(args), args.bronze_checkpoint)
        if args.layer in ("bronze", "all"):
            report = verify(spark, args.manifest, args.table_path, args.versions,
                            args.bronze_checkpoint)
        if args.layer == "gold" or (args.layer == "all" and args.gold):
            gold = gold_section(spark, args.silver_path, args.late_path, args.control_path,
                                args.replays_path, args.gold_path)
    finally:
        spark.stop()

    notes: list[str] = []
    failed = False
    if report:
        result, notes = evaluate(report, args.fail_on_duplicates)
        failed = result == "FAIL"
    else:
        report = {"manifest": str(args.manifest)}
    if silver is not None:
        s_failed, s_notes = evaluate_silver(silver)
        silver["result"] = "FAIL" if s_failed else "PASS"
        silver["notes"] = s_notes
        report["silver"] = silver
        failed = failed or s_failed
        notes += [f"silver: {n}" for n in s_notes]
    not_checkable = bool(silver and ((silver.get("dlq") or {}).get("r12") or {})
                         .get("unreadable_cuts"))
    if gold is not None:
        g_verdict, g_notes = evaluate_gold(gold)
        gold["result"] = g_verdict
        report["gold"] = gold
        failed = failed or g_verdict == "FAIL"
        not_checkable = not_checkable or g_verdict.startswith("not checkable")
        notes += [f"gold: {n}" for n in g_notes]
    result = "FAIL" if failed else ("NOT CHECKABLE" if not_checkable else "PASS")
    report["layer"] = args.layer
    report["gold_requested"] = gold is not None
    report["fail_on_duplicates"] = args.fail_on_duplicates
    report["notes"] = notes
    report["result"] = result
    print(json.dumps(report, indent=2, default=str))
    return {"PASS": 0, "FAIL": 1}.get(result, 2)


if __name__ == "__main__":
    sys.exit(main())
