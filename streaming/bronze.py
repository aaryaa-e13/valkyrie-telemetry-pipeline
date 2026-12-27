"""Bronze ingestion job: Kafka `game-events` -> Delta table (partitioned by ingest_date).

What it guarantees (Phase 2 slice 2, DECISIONS D2.2):
    * No message is skipped: Kafka offsets are tracked in the checkpoint, and
      failOnDataLoss=true stops the job if retention deleted unread data.
    * A replayed micro-batch is never written twice: every Delta commit
      carries txn(appId = query id, version = batch id), and the sink skips a
      batch it already committed (D2.1, C8/C9). Verify rule R0 checks it:
      (topic, partition, offset) is unique in bronze.
    * Unparseable messages are kept (parse_ok = false, raw_value preserved).
    * JSON and Avro lie mixed in one topic; the first byte tells them apart (`decode`, D5.4).
      An Avro message becomes JSON text in raw_value, so everything after bronze sees one
      format; its bytes stay in raw_bytes.
    * The table is append-only (delta.appendOnly = true): Delta refuses any
      UPDATE/DELETE/MERGE that would remove rows.
    * Start-up guard, both directions: the table's newest txn version for the
      checkpoint's query id must match the checkpoint's last committed batch
      (or be one ahead after a crash). Otherwise exit 2 unless
      BRONZE_ALLOW_REBUILD=1 (streaming/start_guard.py, DECISIONS D2.2).
    * Delta's log cleanup is off (delta.enableExpiredLogCleanup = false): an
      existing table without it is refused at start-up, exit 2, not overridable
      (D4.1); a new table gets it from the session default.

    * Recreated topic: the topic's Kafka ID is kept beside the checkpoint and compared at
      every start; another ID is refused, exit 2 (streaming/topic_guard.py, D4.9).

What it does NOT do (slice 3+): deduplicate events, handle late data with
watermarks, or MERGE. Duplicate events in Kafka produce duplicate rows here
(one row per Kafka message, D1.14).

Run (inside the Spark container):
    python -m streaming.bronze
"""

from __future__ import annotations

import logging
import os
import signal
import sys
from collections.abc import Callable, Mapping
from functools import partial, reduce
from types import FrameType
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import StringType, StructField, StructType

from common.delta_log import latest_txn_in_commits, newest_checkpoint_files
from common.logging_setup import setup_logging
from common.registry import Registry
from streaming import known_schemas, topic_guard
from streaming import log_protection as lp
from streaming.config import BronzeJobConfig, delta_snapshot_partitions_from_env
from streaming.progress import ProgressLogger
from streaming.schemas import (
    BAD_AVRO,
    DECODE_ERROR,
    EVENT_JSON_SCHEMA,
    EVENT_TIME_FORMAT,
    JSON_SCHEMA,
    NEW_EVENT_COLUMNS,
    RAW_BYTES,
    REQUIRED_FIELDS,
    SCHEMA_ID,
    UNKNOWN_SCHEMA_ID,
)
from streaming.spark_session import build_spark, quiet_logs
from streaming.start_guard import BronzeStartupError, decide, read_checkpoint_state

log = logging.getLogger("streaming.bronze")

PARTITION_COLUMN = "ingest_date"
APPEND_ONLY_PROPERTY = "delta.appendOnly"
EXIT_REFUSED = 2  # start-up refused (guard or table check); 1 = runtime failure


TEXT_TIME = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"     # the sessions' time zone is UTC (spark_session)
FIRST_TIME, END_OF_TIME = "0001-01-01 00:00:00", "10000-01-01 00:00:00"


def in_calendar(time: Column) -> Column:
    return ((time >= F.lit(FIRST_TIME).cast("timestamp"))
            & (time < F.lit(END_OF_TIME).cast("timestamp")))


def _event_as_json(event: Column) -> Column:
    """A decoded Avro event as the JSON text that a JSON sender would have written. A time outside
    the years 1 to 9999 has no such text: its number of milliseconds goes in, which no reader takes
    for a time (dead letter bad_event_time)."""
    time = event["event_time"]
    text = F.when(in_calendar(time), F.date_format(time, TEXT_TIME)).otherwise(
        F.unix_millis(time).cast("string"))
    return F.to_json(event.withField("event_time", text), {"ignoreNullFields": "false"})


def decode(df: DataFrame, schemas: Mapping[int, str]) -> DataFrame:
    """`value` (Kafka's bytes) -> raw_value, raw_bytes, schema_id, decode_error (D5.4).

    Not Avro (no zero byte first): raw_value is the text, the other three are NULL.
    Avro: raw_bytes is the whole value, schema_id its number, and
        the number is not in `schemas`           unknown_schema_id, raw_value NULL
        the bytes are not one event of it        bad_avro, raw_value NULL
        else                                     raw_value is the event as JSON
    "Not one event" also means too many bytes: the event, written again, must give the same bytes.
    Without that check a message with a wrong number could pass for an event with odd values.
    """
    from pyspark.sql.avro.functions import from_avro, to_avro

    value, number, body = F.col("value"), F.col(SCHEMA_ID.name), F.col("_body")
    is_avro = F.coalesce(F.substring(value, 1, 1) == F.expr("X'00'"), F.lit(False))
    out = (df.withColumn(RAW_BYTES.name, F.when(is_avro, value))
           .withColumn(SCHEMA_ID.name, F.when(is_avro & (F.length(value) >= 5), F.conv(
               F.hex(F.substring(value, 2, 4)), 16, 10).cast("long")))
           .withColumn("_body", F.when(is_avro, F.expr("substring(value, 6)"))))
    for n, schema in sorted(schemas.items()):
        event = F.col(f"_event_{n}")
        # Bytes that do not decode give an event whose every field is NULL, also the required ones.
        out = out.withColumn(f"_event_{n}", F.when(number == n, from_avro(
            body, schema, {"mode": "PERMISSIVE"})))
        good = event["event_id"].isNotNull() & (to_avro(event, schema) == body)
        for f in out.schema[f"_event_{n}"].dataType.fields:      # type: ignore[attr-defined]
            if isinstance(f.dataType, StringType):               # JSON would hide broken text
                good = good & F.coalesce(F.is_valid_utf8(event[f.name]), F.lit(True))
        out = out.withColumn(f"_text_{n}", F.when(good, _event_as_json(event)))
    event_text = F.coalesce(F.lit(None).cast("string"), *(f"_text_{n}" for n in schemas))
    known = number.isin(*schemas) if schemas else F.lit(False)
    out = out.withColumn("raw_value", F.when(is_avro, event_text).otherwise(value.cast("string")))
    return out.withColumn(DECODE_ERROR.name, F.when(
        is_avro & ~F.coalesce(known, F.lit(False)), UNKNOWN_SCHEMA_ID).when(
        is_avro & F.col("raw_value").isNull(), BAD_AVRO)).drop(
        "_body", *(f"_{what}_{n}" for n in schemas for what in ("event", "text")))


def with_event(df: DataFrame) -> DataFrame:
    """raw_value -> `_e`, the event's fields as JSON gives them (event_time still a text)."""
    return df.withColumn("_e", F.from_json(F.col("raw_value"), JSON_SCHEMA,
                                           {"mode": "PERMISSIVE"}))


def event_column(name: str) -> Column:
    """One field of `_e`. try_to_timestamp returns NULL on bad input instead of raising (ANSI).
    But it does raise on a year that Spark's 64 bits do not hold, and Python and Postgres have no
    year outside 1 to 9999. Each of these ended the job, at every start again (WHAT_BROKE, Phase 5).
    So a time outside those years is no time."""
    if name == "event_time":
        text = F.col("_e.event_time")
        # A year of more than 4 digits has a sign. An offset can bring the year 10000 back to 9999.
        year = F.regexp_extract(text, "^[+]([0-9]+)-", 1).try_cast("long")
        odd = text.startswith("-") | F.coalesce(year > 10000, F.lit(False))
        time = F.try_to_timestamp(F.when(~odd, text), F.lit(EVENT_TIME_FORMAT))
        return F.when(in_calendar(time), time).alias(name)
    return F.col(f"_e.{name}").alias(name)


def parse_ok() -> Column:
    return F.coalesce(reduce(lambda acc, c: acc & c,
                             [F.col(name).isNotNull() for name in REQUIRED_FIELDS]), F.lit(False))


def to_raw_rows(kafka_df: DataFrame, schemas: Mapping[int, str] | None = None) -> DataFrame:
    """Turn Kafka records into raw event rows. Pure transformation (no I/O).

    Input columns (Kafka source): key, value, topic, partition, offset, timestamp.
    Output: parsed event fields, parse_ok, Kafka metadata, raw_value,
    ingest_time and ingest_date; then the fields of schema version 2 and what `decode` keeps of
    an Avro message. `schemas`: number -> Avro schema (streaming/known_schemas.py); none: every
    Avro message is an unknown_schema_id.

    Malformed JSON or bad field types never fail the batch: the affected
    fields become NULL and parse_ok is false. The raw message is always kept.
    """
    raw = decode(kafka_df.select(
        "value",
        F.col("key").cast("string").alias("kafka_key"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    ), schemas or {})
    kept = (RAW_BYTES.name, SCHEMA_ID.name, DECODE_ERROR.name)
    rows = with_event(raw).select(
        *(event_column(f.name) for f in EVENT_JSON_SCHEMA.fields),
        "kafka_key", "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp",
        "raw_value", *(event_column(name) for name in NEW_EVENT_COLUMNS), *kept,
    )
    rows = (rows.withColumn("parse_ok", parse_ok())
            .withColumn("ingest_time", F.current_timestamp())      # one value per micro-batch
            .withColumn("ingest_date", F.to_date(F.col("ingest_time"))))
    last = (*NEW_EVENT_COLUMNS, *kept)
    return rows.select(*(c for c in rows.columns if c not in last), *last)


def decode_again(rows: DataFrame, schemas: Mapping[int, str]) -> DataFrame:
    """Bronze rows of Avro messages, decoded from their bytes once more (a replay, D5.4). What
    does not come from the message, like ingest_time, stays."""
    made = {*(f.name for f in JSON_SCHEMA.fields), RAW_BYTES.name, SCHEMA_ID.name,
            DECODE_ERROR.name, "raw_value", "parse_ok"}
    kept = [c for c in rows.columns if c not in made]
    raw = decode(rows.select(*kept, F.col(RAW_BYTES.name).alias("value")), schemas)
    return with_event(raw).select(
        *kept, *(event_column(f.name) for f in JSON_SCHEMA.fields), "raw_value",
        RAW_BYTES.name, SCHEMA_ID.name, DECODE_ERROR.name).withColumn("parse_ok", parse_ok())


def bronze_schema(source_df: DataFrame) -> StructType:
    """Schema of the bronze table: to_raw_rows' output with every column nullable.

    A DataFrame write would also create nullable columns. Explicit NOT NULL
    columns would make later schema changes (Phase 5) and replays stricter
    than Phase 1 for no gain: R0 and parse_ok already cover the key columns.
    """
    return StructType([StructField(f.name, f.dataType, True, f.metadata)
                       for f in to_raw_rows(source_df).schema.fields])


def table_has_data(spark: SparkSession, table_path: str) -> bool:
    """True if a Delta table exists at the path and has at least one row."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, table_path):
        return False
    return spark.read.format("delta").load(table_path).limit(1).count() > 0


def table_txn_version(spark: SparkSession, table_path: str, app_id: str) -> int | None:
    """Newest txn version the table holds for `app_id` (a query id), or None.

    Reads commit JSONs first (stdlib, newest first). Only if log cleanup has
    removed older commits and none of the remaining ones has the txn, it reads
    the newest Delta checkpoint Parquet with Spark (txn actions live there).
    """
    v, complete = latest_txn_in_commits(table_path, app_id)
    if v is not None or complete:
        return v
    files = newest_checkpoint_files(table_path)
    if not files:
        raise BronzeStartupError(f"Delta table {table_path}: commit files before the oldest "
                                 "remaining one are gone and there is no Delta checkpoint")
    rows = (spark.read.parquet(*[str(f) for f in files])
            .where(F.col("txn").isNotNull() & (F.col("txn.appId") == app_id))
            .agg(F.max("txn.version").alias("v")).first())
    return None if rows is None or rows["v"] is None else int(rows["v"])


def check_checkpoint_guard(spark: SparkSession, table_path: str, checkpoint_path: str,
                           allow_rebuild: bool) -> str:
    """Refuse to start when checkpoint and table disagree (both directions).

    One rule (streaming/start_guard.py): the table's newest txn version T for
    the checkpoint's query id must equal the checkpoint's newest committed batch
    C, or be C + 1 after a crash between the Delta commit and commits/C+1.
    Covers:
      * table has data, checkpoint missing/empty: a new checkpoint means a NEW
        query id, so Delta's txn cannot recognise the old batches and every
        message would be appended again;
      * checkpoint has batches, table missing or without a txn for this query
        id: resuming would skip every row before the checkpoint's offsets;
      * table behind (restored from an older copy) or ahead of the checkpoint.

    Returns:
        "fresh", "resume", or "rebuild" (refusal overridden by
        BRONZE_ALLOW_REBUILD=1, logged as a WARNING).

    Raises:
        BronzeStartupError: refused, and allow_rebuild is False.
    """
    state = read_checkpoint_state(checkpoint_path)
    txn = (table_txn_version(spark, table_path, state.query_id)
           if state.query_id and state.last_planned is not None else None)
    decision = decide(state, txn, lambda: table_has_data(spark, table_path))
    fields = {"table_path": table_path, "checkpoint_path": checkpoint_path,
              "query_id": state.query_id, "checkpoint_planned": state.last_planned,
              "checkpoint_committed": state.last_committed, "table_txn": txn}
    if decision.mode != "refuse":
        log.info("start-up state", extra={"fields": {**fields, "mode": decision.mode,
                                                     "note": decision.note}})
        return decision.mode
    message = (f"bronze table {table_path} and checkpoint {checkpoint_path} disagree: "
               f"{decision.problem}. Restore the matching checkpoint/table, or set "
               "BRONZE_ALLOW_REBUILD=1 if that is really intended (DECISIONS D2.2).")
    if not allow_rebuild:
        raise BronzeStartupError(message)
    log.warning("REBUILD: starting although checkpoint and table disagree",
                extra={"fields": {**fields, "problem": decision.problem}})
    return "rebuild"


def ensure_bronze_table(spark: SparkSession, table_path: str, schema: StructType) -> None:
    """Create the bronze table if absent; check partitioning and appendOnly either way.

    A table from before Phase 5 gets the columns it lacks (nullable, at the end; WARNING). Columns
    that this code does not know are left alone.

    Raises:
        BronzeStartupError: the existing table is not partitioned by
            ingest_date only, or is not append-only.
    """
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, table_path):
        (DeltaTable.createIfNotExists(spark).location(table_path).addColumns(schema)
         .partitionedBy(PARTITION_COLUMN).property(APPEND_ONLY_PROPERTY, "true").execute())
        log.info("bronze table created", extra={"fields": {"table_path": table_path}})
    detail = DeltaTable.forPath(spark, table_path).detail().first()
    problems = []
    if list(detail["partitionColumns"]) != [PARTITION_COLUMN]:
        problems.append(f"partition columns {list(detail['partitionColumns'])} "
                        f"(expected ['{PARTITION_COLUMN}'])")
    if (detail["properties"] or {}).get(APPEND_ONLY_PROPERTY) != "true":
        problems.append(f"{APPEND_ONLY_PROPERTY} is not 'true'")
    if problems:
        raise BronzeStartupError(f"bronze table {table_path}: " + "; ".join(problems))
    add_missing_columns(spark, table_path, schema, "bronze", "Phase 5")


def add_missing_columns(spark: SparkSession, path: str, schema: StructType, what: str,
                        why: str) -> None:
    """ALTER TABLE ADD COLUMNS for the schema's columns the table lacks (nullable).

    Scalar adds on an append-only table: VERIFIED (D2.4); array/map adds: VERIFIED
    (slice 0, P2). Logged as WARNING "upgrade"."""
    have = set(spark.read.format("delta").load(path).columns)
    missing = [f for f in schema.fields if f.name not in have]
    if not missing:
        return
    cols = ", ".join(f"`{f.name}` {f.dataType.simpleString().upper()}" for f in missing)
    spark.sql(f"ALTER TABLE delta.`{path}` ADD COLUMNS ({cols})")
    log.warning(f"upgrade: {what} columns added ({why})", extra={"fields": {
        "table_path": path, "columns": [f.name for f in missing]}})


def topic_check(spark: SparkSession, cfg: BronzeJobConfig, listener: ProgressLogger,
                should_stop: Callable[[], bool]) -> Callable[[str], None]:
    """The job's topic-ID check for `prepare_bronze`: compare, then give the ID to the
    listener, which writes it into bronze's status file (D4.9)."""
    def check(mode: str) -> None:
        listener.set_topic_id(cfg.query_name, topic_guard.check_topic_id(
            cfg.checkpoint_path, cfg.topic,
            partial(topic_guard.read_from_kafka, spark, cfg.bootstrap_servers, cfg.topic),
            should_stop, resuming=mode == "resume", check_off=cfg.topic_id_check_off))
    return check


def prepare_bronze(spark: SparkSession, cfg: BronzeJobConfig, source_df: DataFrame,
                   check_topic: Callable[[str], None] | None = None,
                   should_stop: Callable[[], bool] = lambda: False) -> str:
    """Start-up checks: an existing bronze table must have Delta's log cleanup off (D4.1;
    read from its JSON log, before any write), then the guard (it must see the table as it
    was), then the registry is asked for the schemas' numbers (streaming/known_schemas.py),
    then `check_topic(mode)` (`topic_check`; the job always gives it, tests without Kafka leave
    it out), then the schemas are kept, then create/check the table (a new one gets the property
    from the session default). Asking comes before the topic's check because that one writes a
    file: a start that the missing registry refuses writes nothing. `should_stop` ends the wait
    for the registry. Returns the guard's mode. Raises BronzeStartupError, and what
    streaming.topic_guard raises when Kafka does not answer or a stop ends a wait."""
    if problems := lp.unprotected({"bronze": cfg.table_path}):
        raise BronzeStartupError(lp.refusal("bronze", problems))
    mode = check_checkpoint_guard(spark, cfg.table_path, cfg.checkpoint_path,
                                  cfg.allow_rebuild)
    answer = known_schemas.ask(cfg.checkpoint_path, cfg.topic,
                               Registry(cfg.registry_url) if cfg.registry_url else None,
                               should_stop)
    if check_topic is None:
        log.warning("the topic's ID was not checked: prepare_bronze got no check")
    else:
        check_topic(mode)
    known_schemas.learn(cfg.checkpoint_path, cfg.topic, answer)
    ensure_bronze_table(spark, cfg.table_path, bronze_schema(source_df))
    return mode


def start_bronze_query(source_df: DataFrame, cfg: BronzeJobConfig,
                       trigger: dict[str, Any] | None = None) -> StreamingQuery:
    """Start the append-only Delta streaming write of to_raw_rows(source_df), with the schemas
    that `prepare_bronze` left beside the checkpoint.

    Args:
        source_df: Kafka-shaped streaming DataFrame (key, value, topic,
            partition, offset, timestamp).
        cfg: job settings (query name, table and checkpoint paths, trigger).
        trigger: Spark trigger kwargs; default processingTime=cfg.trigger_interval.
            Tests pass {"availableNow": True}.
    """
    known = known_schemas.load(cfg.checkpoint_path)
    writer = (
        to_raw_rows(source_df, {n: k.schema for n, k in known.items()})
        .writeStream.queryName(cfg.query_name)
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", cfg.checkpoint_path)
        .partitionBy(PARTITION_COLUMN)
    )
    writer = writer.trigger(**(trigger or {"processingTime": cfg.trigger_interval}))
    return writer.start(cfg.table_path)


def kafka_source(spark: SparkSession, cfg: BronzeJobConfig) -> DataFrame:
    """Lazy Kafka source: nothing connects to Kafka until the query starts."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.bootstrap_servers)
        .option("subscribe", cfg.topic)
        .option("startingOffsets", cfg.starting_offsets)
        .option("maxOffsetsPerTrigger", cfg.max_offsets_per_trigger)
        .option("failOnDataLoss", str(cfg.fail_on_data_loss).lower())
        .load()
    )


def run(cfg: BronzeJobConfig, master: str, driver_memory: str) -> int:
    """Start the streaming query and block until it stops. Returns an exit code:
    0 stopped cleanly, 1 failed, 2 start-up refused (BronzeStartupError)."""
    snapshot_partitions = delta_snapshot_partitions_from_env()
    spark = build_spark(cfg.query_name, master, driver_memory,
                        delta_snapshot_partitions=snapshot_partitions)
    quiet_logs(spark)
    listener = ProgressLogger({cfg.query_name: cfg.status_path})
    spark.streams.addListener(listener)
    log.info("starting", extra={"fields": {
        "spark_version": spark.version, "master": master, "driver_memory": driver_memory,
        "topic": cfg.topic, "table_path": cfg.table_path,
        "checkpoint_path": cfg.checkpoint_path, "status_path": cfg.status_path,
        "trigger": cfg.trigger_interval, "allow_rebuild": cfg.allow_rebuild,
        "max_offsets_per_trigger": cfg.max_offsets_per_trigger,
        "delta_snapshot_partitions": snapshot_partitions or "default (50)"}})

    try:
        kafka_df = kafka_source(spark, cfg)
        # No stop handler yet here (unlike the pipeline's): a SIGTERM ends this process.
        mode = prepare_bronze(spark, cfg, kafka_df,
                              topic_check(spark, cfg, listener, lambda: False))
        log.info("bronze table ready", extra={"fields": {
            "mode": mode, "table_path": cfg.table_path}})
        query = start_bronze_query(kafka_df, cfg)
    except BronzeStartupError as exc:
        log.error("start-up refused", extra={"fields": {"error": str(exc)}})
        spark.stop()
        return EXIT_REFUSED
    except Exception as exc:  # e.g. unwritable output path, bad options
        # Py4J errors carry the full Java stack trace; log only the first line.
        log.error("failed to start query", extra={"fields": {
            "error_type": type(exc).__name__, "error": str(exc).strip().splitlines()[0][:500]}})
        spark.stop()
        return 1

    # Graceful shutdown: `docker stop` sends SIGTERM. We only set a flag here and
    # stop the query from the main loop (calling Spark inside a signal handler
    # could deadlock the Py4J connection).
    stop_requested = {"value": False}

    def _request_stop(signum: int, _frame: FrameType | None) -> None:
        log.info("stop requested", extra={"fields": {"signal": signum}})
        stop_requested["value"] = True

    signal.signal(signal.SIGTERM, _request_stop)
    signal.signal(signal.SIGINT, _request_stop)

    while query.isActive and not stop_requested["value"]:
        query.awaitTermination(timeout=2)

    if stop_requested["value"] and query.isActive:
        query.stop()  # an interrupted batch is re-run from the checkpoint on restart
    exc = query.exception()
    spark.stop()
    if exc is not None:
        log.error("query terminated with error", extra={"fields": {"error": str(exc)}})
        return 1
    return 0


def main() -> int:
    """Entry point: read config from env and run the job."""
    cfg = BronzeJobConfig.from_env()
    setup_logging(cfg.log_level, component="bronze")
    logging.getLogger("py4j").setLevel(logging.WARNING)  # Py4J gateway chatter
    master = os.environ.get("SPARK_MASTER", "local[4]")
    driver_memory = os.environ.get("SPARK_DRIVER_MEMORY", "2g")
    return run(cfg, master, driver_memory)


if __name__ == "__main__":
    sys.exit(main())
