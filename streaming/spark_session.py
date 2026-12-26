"""One place that builds VALKYRIE's local-mode SparkSessions (with Delta Lake).

Delta's SQL extension and catalog are *static* settings: they must be set
before the session starts and cannot be added later. Keeping them here means
the streaming job, verify and the Spark tests cannot drift apart
(tests/spark/conftest.py imports DELTA_CONF). DELTA_CONF also turns Delta's log
cleanup off for every new table (D4.1). The Delta jars themselves are
baked into the image at build time (DECISIONS D2.1); nothing is downloaded.

The slice 1 gate (streaming/delta_compat_check.py) keeps its own session on
purpose: it is a frozen check of the stack, not of our wrappers.
"""

from __future__ import annotations

from collections.abc import Mapping

from pyspark.sql import SparkSession

from streaming.config import nmt_java_options_from_env

SNAPSHOT_PARTITIONS_CONF = "spark.databricks.delta.snapshotPartitions"
# Every table a session of ours creates gets delta.enableExpiredLogCleanup = false, so Delta
# never deletes its old commit files (Phase 4 slice 1, D4.0 D1, D4.1). Delta merges
# `spark.databricks.delta.properties.defaults.<key without "delta.">` into a NEW table's
# properties (DeltaConfigs.mergeGlobalConfigs); a property set at creation wins over it,
# and an existing table keeps its own (pin L4, tests/spark/test_phase4_log_pins.py). The
# 10 live tables got the property by ALTER (make log-protect); the job, gold and replay
# refuse a table without it (streaming/log_protection.py).
LOG_CLEANUP_DEFAULT_CONF = "spark.databricks.delta.properties.defaults.enableExpiredLogCleanup"

DELTA_CONF: dict[str, str] = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    LOG_CLEANUP_DEFAULT_CONF: "false",
}


# An Avro text says its length first, and the reader takes that much memory before it looks at
# the rest. A damaged message can claim 2 GB; that would end the job, at every start again. No
# Kafka message here is over 1 MiB (the broker's limit), so neither is any part of one (D5.4).
AVRO_LIMIT_BYTES = 1024 * 1024
AVRO_LIMITS = " ".join(f"-Dorg.apache.avro.limits.{what}.maxLength={AVRO_LIMIT_BYTES}"
                       for what in ("string", "bytes", "collectionItems"))


# Spark joins by sending one side to every task as a table in memory if it looks smaller than
# this. It measures the compressed rows, and the table in memory is many times larger: with
# Spark's own 10 MB a catch-up batch filled the job's heap and ended the job (D10.8). Only for the
# streaming job; gold and verify have sessions of their own.
JOB_CONF = {"spark.sql.autoBroadcastJoinThreshold": "1m"}

AVRO_WRITER = "org.apache.spark.sql.avro.AvroSerializer"


def java_conf() -> dict[str, str]:
    """The JVM's own options: Avro's limits, and Native Memory Tracking if SPARK_NMT is set.

    It works like spark.driver.memory: PySpark passes it to the JVM launcher, so it must be
    set before the JVM starts (VERIFIED with jcmd VM.command_line, D4.6).
    """
    return {"spark.driver.extraJavaOptions":
            " ".join(o for o in (AVRO_LIMITS, nmt_java_options_from_env()) if o)}


def build_spark(app_name: str, master: str, driver_memory: str,
                shuffle_partitions: int = 8,
                extra: Mapping[str, str] | None = None,
                delta_snapshot_partitions: int | None = None) -> SparkSession:
    """Create (or reuse) a local-mode SparkSession with Delta enabled.

    spark.driver.memory must be set before the JVM starts; PySpark passes
    builder configs to the JVM launcher, so this works when the caller was
    started with plain `python` (not inside an existing JVM).

    Args:
        app_name: Spark application name (shown in the UI and logs).
        master: e.g. "local[4]".
        driver_memory: JVM heap, e.g. "2g".
        shuffle_partitions: the default 200 is for clusters, not a laptop.
        extra: further settings, applied last (they win over the ones set here).
        delta_snapshot_partitions: tasks Delta uses to rebuild a table snapshot;
            None keeps Delta's default (50). See DECISIONS D2.3.
    """
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.session.timeZone", "UTC")  # ingest_date is a UTC date
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.ui.showConsoleProgress", "false")
    )
    conf = {**DELTA_CONF, **java_conf()}
    if delta_snapshot_partitions is not None:
        conf[SNAPSHOT_PARTITIONS_CONF] = str(delta_snapshot_partitions)
    for key, value in {**conf, **(extra or {})}.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def quiet_logs(spark: SparkSession) -> None:
    """Only warnings and errors from Spark, and only errors from one class.

    `to_avro` (streaming/bronze.py) warns for every task that a NULL would end the write. Our NULLs
    never get there: only an event whose fields were read is written again. It was over 4,000 lines
    in an hour, five of every six in the job's log (D5.7)."""
    spark.sparkContext.setLogLevel("WARN")
    log4j = spark._jvm.org.apache.logging.log4j                    # type: ignore[union-attr]
    log4j.core.config.Configurator.setLevel(AVRO_WRITER, log4j.Level.ERROR)


# Delta refuses time travel to a non-newest version whose commit is older than
# delta.deletedFileRetentionDuration (7 days) by default (slice 6 pin V6). A process that
# reads RECORDED CUTS (verify, gold, replay; maintenance's version checks) turns that off
# in its own session (D3.11, D1 A / D2 B). Safe here because the tables are append-only and
# VACUUM deletes only files no version lists; a file that is missing anyway must fail the
# read, so spark.sql.files.ignoreMissingFiles has to stay false. The streaming job never
# calls this (pin V7: it needs no time travel).
TIME_TRAVEL_RETENTION_CHECK = \
    "spark.databricks.delta.vacuum.enforceTimeTravelWithinDeletedFileRetentionDuration"
IGNORE_MISSING_FILES = "spark.sql.files.ignoreMissingFiles"


class UnsafeSessionError(RuntimeError):
    """The session would skip missing files silently."""


def allow_recorded_cut_reads(spark: SparkSession) -> None:
    """Let this session read recorded cuts older than 7 days (see above). Idempotent.

    Raises:
        UnsafeSessionError: spark.sql.files.ignoreMissingFiles is not false.
    """
    ignore = str(spark.conf.get(IGNORE_MISSING_FILES, "false")).strip().lower()
    if ignore != "false":
        raise UnsafeSessionError(f"{IGNORE_MISSING_FILES} is {ignore!r}: a missing data file "
                                 "would be skipped silently; it must be false")
    spark.conf.set(TIME_TRAVEL_RETENTION_CHECK, "false")
