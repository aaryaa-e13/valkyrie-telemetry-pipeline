"""The Spark container's job: bronze and silver streaming queries in one process.

Start-up, in order (STEPS). The SIGTERM/SIGINT handlers are installed first of all, before
the lease check (D4.3): a stop request during start-up is honoured after the step in
progress, what has started is stopped, then `spark.stop()`, exit 0.
    0. writer lease: refuse while `writer.lease` exists, before the JVM starts
       (a replay is writing; streaming/lease.py, D3.8)
    1. JVM: the Spark session
    2. bronze: log cleanup off (D4.1), guard, the topic's ID (D4.9), create/check table
       (streaming/bronze.py, D2.2). Kafka silent: up to 30 s of tries; a stop request ends
       them. Still silent: silver's guards run before the job gives up, so a refusal that
       needs a person (exit 2) is not hidden behind "Kafka is silent" (exit 1). Before that the
       schema registry is asked. Silent, and no schema known yet: the same 30 s, then exit 2 (D5.4)
    3. silver: log cleanup off on its 6 tables (D4.1), guard, create/check tables
       (streaming/silver.py, D2.3)
    4. start bronze (Kafka -> bronze), then 5. silver (bronze -> silver)
Both guards run before any query starts, so a refusal never leaves one query running alone.

This module imports no pyspark when it loads: the Spark steps (SparkSteps) import it when
they run. So the handlers are in place a fraction of a second after the process starts,
and the start-up sequence is unit-tested with fakes (tests/unit/test_pipeline_stop.py).

Failure policy (DECISIONS D2.3): if either query stops with an error, the other
is stopped too and the process exits 1. A broken silver therefore also stops
bronze ingestion: it fails loudly instead of letting bronze run on while silver
silently falls behind. Kafka's 7-day retention is the buffer: after a fix,
bronze resumes from its checkpoint and nothing is lost if the outage is shorter.

Exit codes: 0 stopped cleanly (SIGTERM/SIGINT), also during start-up (D4.3), 1 a query
failed or could not start (also: Kafka silent for 30 s at the start, D4.9), 2 start-up
refused by a guard or table check, also for a recreated topic (D4.9), or a silver batch
refused because the checkpoint cannot say whether it re-reads bronze's snapshot
(SnapshotStatusError, D2.4 A2: never defaulted).

Run (inside the Spark container):
    python -m streaming.pipeline
"""

from __future__ import annotations

import logging
import os
import signal
import sys
import time
from collections.abc import Callable
from types import FrameType
from typing import TYPE_CHECKING, Any, Protocol, TypeVar

from common.logging_setup import setup_logging
from streaming import faults, lease
from streaming.config import (
    BronzeJobConfig,
    SilverJobConfig,
    delta_snapshot_partitions_from_env,
)
from streaming.start_guard import BronzeStartupError
from streaming.topic_guard import StopDuringWait, TopicIdUnavailable

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.streaming import StreamingQuery

    from streaming.progress import ProgressLogger

log = logging.getLogger("streaming.pipeline")
# The same value as streaming.bronze.EXIT_REFUSED, not imported: bronze imports pyspark.
EXIT_REFUSED = 2
# SnapshotStatusError puts its class name first in its message; Spark wraps the
# Python exception in a StreamingQueryException whose text contains it.
SNAPSHOT_STATUS_MARKER = "SnapshotStatusError: "
# The start-up steps, in order (D4.3). A stop request is honoured after each of the first
# five; from the last one on, the supervise loop sees it.
STEPS = ("lease check", "JVM start", "bronze prepare", "silver prepare",
         "bronze query start", "silver query start")
# How an error says that the JVM went away (plan section 8, risk: if Docker's init also
# signalled the JVM). After a stop request such an error during start-up exits 0, with
# both logged; any other error exits 1, as before.
JVM_GONE_TYPES = frozenset({"Py4JNetworkError", "ConnectionRefusedError",
                            "ConnectionResetError", "BrokenPipeError"})
JVM_GONE_TEXT = ("JAVA_GATEWAY_EXITED",)
T = TypeVar("T")


class StopRequest:
    """The SIGTERM/SIGINT flag (D4.3).

    The handler only records the signal: Spark is never called from a signal handler (a
    Py4J call there could deadlock). Python runs the handler in the main thread as soon as
    the signal arrives; a blocking call it interrupts then goes on (PEP 475), so the step in
    progress always finishes. `step` is set by the start-up code, so the log says where
    the request arrived.
    """

    def __init__(self) -> None:
        self.signum: int | None = None
        self.at: float | None = None          # time.monotonic() of the first request
        self.during: str | None = None        # the step in progress when it arrived
        self.step = "not started"
        self._previous: dict[int, Any] = {}

    @property
    def requested(self) -> bool:
        return self.signum is not None

    def handle(self, signum: int, _frame: FrameType | None) -> None:
        log.info("stop requested", extra={"fields": {"signal": signum, "during": self.step}})
        if self.signum is None:
            self.signum, self.at, self.during = signum, time.monotonic(), self.step

    def install(self) -> None:
        for s in (signal.SIGTERM, signal.SIGINT):
            self._previous[s] = signal.signal(s, self.handle)

    def restore(self) -> None:
        """Put the earlier handlers back (the job exits right after; a test process goes on)."""
        for s, h in self._previous.items():
            signal.signal(s, h if h is not None else signal.SIG_DFL)
        self._previous.clear()


class Steps(Protocol):
    """The job's start-up steps: SparkSteps, or fakes in the unit tests."""

    lease_path: str
    should_stop: Callable[[], bool]     # set by start_and_supervise; for a step that waits

    def check_lease(self) -> None: ...
    def start_jvm(self) -> None: ...
    def prepare_bronze(self) -> str: ...
    def prepare_silver(self) -> str: ...
    def start_bronze(self) -> StreamingQuery: ...
    def start_silver(self) -> StreamingQuery: ...
    def stop_jvm(self) -> None: ...


class SparkSteps:
    """The real steps. Each imports the Spark modules it needs when it runs."""

    def __init__(self, bcfg: BronzeJobConfig, scfg: SilverJobConfig, master: str,
                 driver_memory: str) -> None:
        self.bcfg, self.scfg = bcfg, scfg
        self.master, self.driver_memory = master, driver_memory
        self.lease_path = scfg.lease_path
        self.should_stop: Callable[[], bool] = lambda: False
        self._listener: ProgressLogger | None = None
        self._spark: SparkSession | None = None
        self._kafka_df: DataFrame | None = None

    @property
    def spark(self) -> SparkSession:
        if self._spark is None:
            raise RuntimeError("the JVM has not been started")
        return self._spark

    def check_lease(self) -> None:
        lease.refuse_if_held(self.scfg.lease_path)   # before the JVM: a replay is writing

    def start_jvm(self) -> None:
        from streaming.progress import ProgressLogger
        from streaming.spark_session import JOB_CONF, build_spark, quiet_logs

        bcfg, scfg = self.bcfg, self.scfg
        snapshot_partitions = delta_snapshot_partitions_from_env()
        self._spark = build_spark("valkyrie-pipeline", self.master, self.driver_memory,
                                  extra=JOB_CONF,
                                  delta_snapshot_partitions=snapshot_partitions)
        quiet_logs(self.spark)
        self._listener = ProgressLogger({bcfg.query_name: bcfg.status_path,
                                         scfg.query_name: scfg.status_path})
        self.spark.streams.addListener(self._listener)
        log.info("starting", extra={"fields": {
            "spark_version": self.spark.version, "master": self.master,
            "driver_memory": self.driver_memory,
            "topic": bcfg.topic, "bronze_path": bcfg.table_path, "silver_path": scfg.table_path,
            "control_path": scfg.control_path, "trigger": bcfg.trigger_interval,
            "dedupe_horizon_days": scfg.dedupe_horizon_days,
            "watermark_delay_s": scfg.watermark_delay_s, "late_path": scfg.late_path,
            "silver_max_files_per_trigger": scfg.max_files_per_trigger,
            "silver_max_bytes_per_trigger": scfg.max_bytes_per_trigger,
            "delta_snapshot_partitions": snapshot_partitions or "default (50)",
            "bronze_allow_rebuild": bcfg.allow_rebuild,
            "silver_allow_rebuild": scfg.allow_rebuild}})

    def prepare_bronze(self) -> str:
        from streaming.bronze import kafka_source, prepare_bronze, topic_check

        if self._listener is None:
            raise RuntimeError("the JVM has not been started")
        self._kafka_df = kafka_source(self.spark, self.bcfg)
        try:
            return prepare_bronze(self.spark, self.bcfg, self._kafka_df, topic_check(
                self.spark, self.bcfg, self._listener, self.should_stop), self.should_stop)
        except TopicIdUnavailable as exc:
            self._silver_guards_without_kafka(exc)
            raise

    def _silver_guards_without_kafka(self, exc: TopicIdUnavailable) -> None:
        """Kafka stayed silent, so the job will not start. If silver would refuse as well,
        say that instead: waiting for Kafka does not help then (D4.9). Only reads."""
        from streaming.silver import silver_guards

        log.warning("Kafka is silent; checking silver's guards before giving up",
                    extra={"fields": {"error": _first_line(exc)}})
        silver_guards(self.spark, self.scfg)
        if self.should_stop():       # up to 16 s have passed: a stop still exits 0 (D4.3)
            raise StopDuringWait("while silver's guards ran") from exc

    def prepare_silver(self) -> str:
        from streaming.silver import prepare_silver

        return prepare_silver(self.spark, self.scfg)

    def start_bronze(self) -> StreamingQuery:
        from streaming.bronze import start_bronze_query

        if self._kafka_df is None:
            raise RuntimeError("bronze has not been prepared")
        return start_bronze_query(self._kafka_df, self.bcfg)

    def start_silver(self) -> StreamingQuery:
        from streaming.silver import start_silver_query

        return start_silver_query(self.spark, self.scfg)

    def stop_jvm(self) -> None:
        if self._spark is not None:
            self._spark.stop()


def _stop_all(queries: list[StreamingQuery]) -> None:
    for q in queries:
        if q.isActive:
            q.stop()  # an interrupted batch is re-run from the checkpoint on restart


def _first_line(exc: BaseException) -> str:
    lines = str(exc).strip().splitlines()
    return lines[0][:500] if lines else ""


def jvm_gone(exc: BaseException) -> bool:
    """True if the error, or one it was raised from, says that the JVM went away."""
    seen: set[int] = set()
    e: BaseException | None = exc
    while e is not None and id(e) not in seen:
        seen.add(id(e))
        if {c.__name__ for c in type(e).__mro__} & JVM_GONE_TYPES:
            return True
        if any(t in str(e) for t in JVM_GONE_TEXT):
            return True
        e = e.__cause__ or e.__context__
    return False


def _clean_up(steps: Steps, queries: list[StreamingQuery], jvm_started: bool) -> None:
    """Stop what has started. Never raises: the exit code is decided by the caller."""
    try:
        _stop_all(queries)
        if jvm_started:
            steps.stop_jvm()
    except Exception as exc:  # e.g. the JVM is already gone
        log.warning("clean-up after start-up failed", extra={"fields": {
            "error_type": type(exc).__name__, "error": _first_line(exc)}})


def start_and_supervise(steps: Steps, poll_s: float = 2.0) -> int:
    """Install the stop handlers, run the start-up steps, then supervise both queries.

    The handlers are restored before returning (the job exits right after; a test
    process keeps its own handlers).
    """
    stop = StopRequest()
    stop.install()           # first of all: a stop during start-up exits 0, not 143 (D4.3)
    steps.should_stop = lambda: stop.requested
    try:
        return _start_and_supervise(steps, stop, poll_s)
    finally:
        stop.restore()


def _start_and_supervise(steps: Steps, stop: StopRequest, poll_s: float) -> int:
    t0 = time.monotonic()
    queries: list[StreamingQuery] = []
    jvm_started = False

    def step(name: str, fn: Callable[[], T]) -> T:
        stop.step = name
        t = time.monotonic()
        out = fn()
        now = time.monotonic()
        log.info("start-up step done", extra={"fields": {
            "step": name, "step_s": round(now - t, 3), "since_start_s": round(now - t0, 3)}})
        return out

    def stopped(after: str) -> int:
        log.info("stop requested during start-up", extra={"fields": {
            "signal": stop.signum, "arrived_during": stop.during, "after_step": after,
            "wait_s": round(time.monotonic() - (stop.at or time.monotonic()), 3),
            "queries_started": [q.name for q in queries]}})
        _clean_up(steps, queries, jvm_started)
        return 0

    try:
        step(STEPS[0], steps.check_lease)
    except lease.LeaseHeldError as exc:
        log.error("start-up refused", extra={"fields": {"error": str(exc),
                                                       "lease_path": steps.lease_path}})
        return EXIT_REFUSED
    if stop.requested:
        return stopped(STEPS[0])

    current = STEPS[1]
    try:
        jvm_started = True       # from here on a failure may have left a JVM to stop
        step(current, steps.start_jvm)
        if stop.requested:
            return stopped(current)
        current = STEPS[2]
        bmode = step(current, steps.prepare_bronze)
        if stop.requested:
            return stopped(current)
        current = STEPS[3]
        smode = step(current, steps.prepare_silver)
        log.info("tables ready", extra={"fields": {"bronze_mode": bmode, "silver_mode": smode}})
        if stop.requested:
            return stopped(current)
        current = STEPS[4]
        queries.append(step(current, steps.start_bronze))
        if stop.requested:
            return stopped(current)
        current = STEPS[5]
        queries.append(step(current, steps.start_silver))
    except StopDuringWait as exc:      # Kafka (D4.9) or the registry (D5.4) was silent
        log.info("the wait was cut short", extra={"fields": {"why": str(exc)}})
        return stopped(STEPS[STEPS.index(current) - 1])      # this step was not finished
    except BronzeStartupError as exc:  # also SilverStartupError (subclass)
        log.error("start-up refused", extra={"fields": {"error": str(exc)}})
        _clean_up(steps, queries, jvm_started)
        return EXIT_REFUSED
    except Exception as exc:  # e.g. unwritable path, bad options
        if stop.requested and jvm_gone(exc):
            log.warning("stop requested during start-up, and the JVM went away during "
                        "the step", extra={"fields": {
                            "signal": stop.signum, "arrived_during": stop.during,
                            "step": current, "error_type": type(exc).__name__,
                            "error": _first_line(exc)}})
            _clean_up(steps, queries, jvm_started)
            return 0
        log.error("failed to start", extra={"fields": {
            "step": current, "error_type": type(exc).__name__, "error": _first_line(exc)}})
        _clean_up(steps, queries, jvm_started)
        return 1

    # From here a stop request is seen by the supervise loop (also one that arrived
    # while silver was starting): it stops both queries and returns 0.
    stop.step = "running"
    code = supervise(queries, lambda: stop.requested, poll_s)
    steps.stop_jvm()
    return code


def run(bcfg: BronzeJobConfig, scfg: SilverJobConfig, master: str, driver_memory: str) -> int:
    """Start both queries and block until a stop signal or a failure. The stop handlers
    are installed first, before the lease check (D4.3)."""
    return start_and_supervise(SparkSteps(bcfg, scfg, master, driver_memory))


def supervise(queries: list[StreamingQuery], should_stop: Callable[[], bool],
              poll_s: float = 2.0) -> int:
    """Block until a stop request or until any query stops; then stop all queries.

    Returns 0 after a requested stop, 1 if a query failed or stopped on its own,
    2 (EXIT_REFUSED) if a query failed with SnapshotStatusError (D2.4, A2).
    This is the D2.3 failure policy: one failing query stops the other.
    """
    while all(q.isActive for q in queries) and not should_stop():
        queries[0].awaitTermination(timeout=poll_s)
    requested = should_stop()
    failed = [q for q in queries if not q.isActive and q.exception() is not None]
    for q in failed:
        log.error("query terminated with error; stopping the pipeline (D2.3)",
                  extra={"fields": {"query": q.name,
                                    "error": str(q.exception()).splitlines()[0][:500]}})
    if not failed and not requested:
        log.error("a query stopped without error and without a stop request; "
                  "stopping the pipeline", extra={"fields": {
                      "stopped": [q.name for q in queries if not q.isActive]}})
    _stop_all(queries)
    if any(SNAPSHOT_STATUS_MARKER in str(q.exception()) for q in failed):
        return EXIT_REFUSED
    return 1 if failed or not requested else 0


def main() -> int:
    """Entry point: read both configs from env and run."""
    bcfg = BronzeJobConfig.from_env()
    scfg = SilverJobConfig.from_env()
    setup_logging(bcfg.log_level, component="pipeline")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    master = os.environ.get("SPARK_MASTER", "local[4]")
    driver_memory = os.environ.get("SPARK_DRIVER_MEMORY", "2g")
    try:
        faults.configure()      # test-only hooks: inert unless both env vars are set (D2.6)
    except faults.FaultSetupError as exc:
        log.error("start-up refused", extra={"fields": {"error": str(exc)}})
        return EXIT_REFUSED
    return run(bcfg, scfg, master, driver_memory)


if __name__ == "__main__":
    sys.exit(main())
