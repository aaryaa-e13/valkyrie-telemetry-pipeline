"""Where the numbers come from: one class per source (plan of Phase 8, section 6).

Each source gives its metrics or raises. The collector (`collect.py`) then says
`valkyrie_source_up{source} 0` and goes on with the others. So a source never makes a number up:
what is not known is not there.
"""

from __future__ import annotations

import json
import time
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg
from confluent_kafka import Consumer, KafkaException, TopicCollection, TopicPartition
from confluent_kafka.admin import AdminClient
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, Metric

from common.delta_log import DeltaLogError, read_commit
from common.topic_id import canonical_topic_id
from monitoring.exporter.delta_tail import DeltaTail, read_rows

Offsets = dict[int, int]


class SourceError(RuntimeError):
    """This source cannot give its numbers now."""


def gauge(name: str, text: str, values: Mapping[tuple[str, ...], float] | float,
          labels: tuple[str, ...] = ()) -> Metric:
    metric = GaugeMetricFamily(f"valkyrie_{name}", text, labels=labels)
    for key, value in (values.items() if isinstance(values, Mapping) else [((), values)]):
        metric.add_metric(list(key), float(value))
    return metric


def counter(name: str, text: str, values: Mapping[tuple[str, ...], float],
            labels: tuple[str, ...] = ()) -> Metric:
    metric = CounterMetricFamily(f"valkyrie_{name}", text, labels=labels)
    for key, value in values.items():
        metric.add_metric(list(key), float(value))
    return metric


def read_json(path: Path) -> dict[str, Any]:
    try:
        return dict(json.loads(path.read_text(encoding="utf-8")))
    except FileNotFoundError as exc:
        raise SourceError(f"{path.name} is not there") from exc
    except (json.JSONDecodeError, OSError, ValueError) as exc:
        raise SourceError(f"{path.name} cannot be read: {exc}") from exc


def utc(value: Any) -> float:
    """Seconds since 1970 of a time without a zone; the lake's times are UTC."""
    return float((value if value.tzinfo else value.replace(tzinfo=UTC)).timestamp())


# --- Kafka ------------------------------------------------------------------------------------
class Kafka:
    """End offsets and the topic's ID. Asks the broker only: it reads no message, belongs to no
    group and commits nothing, as the harness does."""

    name = "kafka"

    def __init__(self, bootstrap: str, topic: str, timeout_s: float = 4.0) -> None:
        self.topic, self.timeout_s = topic, timeout_s
        quiet = {"bootstrap.servers": bootstrap, "log_level": 0, "socket.timeout.ms": 4000}
        self._consumer = Consumer({**quiet, "group.id": "valkyrie-exporter-never-commits",
                                   "enable.auto.commit": False})
        self._admin = AdminClient(quiet)
        self.ends: Offsets | None = None
        self.topic_id: str | None = None

    def collect(self) -> Iterator[Metric]:
        self.ends = self.topic_id = None                 # an old answer is no answer
        end = time.monotonic() + self.timeout_s
        try:
            topics = self._consumer.list_topics(self.topic, timeout=self.timeout_s).topics
            known = topics[self.topic]
            if known.error is not None or not known.partitions:
                raise SourceError(f"topic {self.topic}: {known.error or 'no partition'}")
            ends = {p: self._consumer.get_watermark_offsets(
                TopicPartition(self.topic, p), timeout=max(0.1, end - time.monotonic()))[1]
                for p in known.partitions}
            answer = self._admin.describe_topics(TopicCollection([self.topic]),
                                                 request_timeout=self.timeout_s)[self.topic]
            self.topic_id = canonical_topic_id(str(answer.result(self.timeout_s).topic_id))
        except (KafkaException, TimeoutError, ValueError) as exc:
            raise SourceError(f"the broker does not answer: {exc}") from exc
        self.ends = ends
        yield gauge("kafka_end_offset", "Messages sent to this partition so far",
                    {(str(p),): n for p, n in ends.items()}, ("partition",))


# --- the streaming job: its two status files and bronze's log -----------------------------------
@dataclass
class Job:
    """What the job has read, from the files that it writes after each batch, and how old the
    oldest message is that silver has not read."""

    status: Path
    bronze_table: Path
    kafka: Kafka
    clock: Any = time.time
    name: str = "job"
    _runs: dict[str, str] = field(default_factory=dict)
    _changes: int = 0
    _seen: list[tuple[float, Offsets]] = field(default_factory=list)
    _bronze: DeltaTail | None = None

    def collect(self) -> Iterator[Metric]:
        status = {q: read_json(self.status / f"{q}.json") for q in ("bronze", "silver")}
        try:
            last = {q: dict(s["last_batch"]) for q, s in status.items()}
            read = {int(p): int(n) for p, n in
                    next(iter(last["bronze"]["end_offset"].values())).items()}
            upto = (int(last["silver"]["end_offset"]["reservoir_version"])
                    - (int(last["silver"]["end_offset"]["index"]) < 0))
            updated = {(q,): datetime.fromisoformat(s["updated_at"].replace("Z", "+00:00")
                                                    ).timestamp() for q, s in status.items()}
        except (KeyError, TypeError, ValueError, StopIteration) as exc:
            raise SourceError(f"a status file has another shape: {exc!r}") from exc
        for query, batch in last.items():
            before = self._runs.get(query)
            if query == "bronze" and before not in (None, batch["run_id"]):
                self._changes += 1
            self._runs[query] = batch["run_id"]
        yield gauge("bronze_offset", "Messages of this partition that bronze has committed",
                    {(str(p),): n for p, n in read.items()}, ("partition",))
        yield gauge("batch_id", "Number of the last finished batch",
                    {(q,): b["batch_id"] for q, b in last.items()}, ("query",))
        yield gauge("batch_rows", "Rows of the last finished batch",
                    {(q,): b["num_input_rows"] for q, b in last.items()}, ("query",))
        yield gauge("batch_seconds", "Duration of the last finished batch",
                    {(q,): b["trigger_ms"] / 1000 for q, b in last.items()}, ("query",))
        yield gauge("batch_finished_timestamp_seconds", "When the last batch was finished",
                    updated, ("query",))
        yield counter("job_run_changes", "Starts of the job that this exporter has seen",
                      {(): self._changes})
        if self._bronze is None:
            self._bronze = DeltaTail(self.bronze_table)
        self._bronze.advance()
        newest = -1 if self._bronze.version is None else self._bronze.version
        yield gauge("silver_lag_versions", "Commits of bronze that silver has not read",
                    max(0, newest - upto))
        if self.kafka.ends is None:                       # then the lag is not known, and not 0
            return
        ends = self.kafka.ends
        yield gauge("bronze_lag_messages", "Messages that bronze has not read",
                    sum(max(0, n - read.get(p, 0)) for p, n in ends.items()))
        done = read if newest <= upto else self._read_by_silver(status["bronze"], upto)
        yield gauge("oldest_waiting_seconds",
                    "Since when the oldest message waits that silver has not read; 0: none waits. "
                    "Counted from the first scrape that saw it, so up to one scrape too low",
                    self._waiting(ends, done))
        known = status["bronze"].get("topic_id")
        if known and self.kafka.topic_id:
            yield gauge("topic_id_match", "1: the topic is the one that the job began with",
                        known == self.kafka.topic_id)

    def _read_by_silver(self, bronze: Mapping[str, Any], upto: int) -> Offsets:
        """Up to which offsets silver has read, when it is behind: the bronze commit that it read
        last names its batch, and the status file knows that batch's offsets. A batch that is too
        old for the file counts as nothing read: the wait is then too long, never too short."""
        if upto < 0:
            return {}
        batches = {int(a["txn"]["version"]) for a in read_commit(self.bronze_table, upto)
                   if "txn" in a}
        for old in reversed(bronze.get("history") or []):
            if int(old["batch_id"]) in batches:
                return {int(p): int(n) for p, n in next(iter(old["end_offset"].values())).items()}
        return {}

    def _waiting(self, ends: Offsets, done: Offsets) -> float:
        now = float(self.clock())
        if not self._seen or self._seen[-1][1] != ends:
            self._seen.append((now, dict(ends)))
        while self._seen and all(done.get(p, 0) >= n for p, n in self._seen[0][1].items()):
            self._seen.pop(0)
        return now - self._seen[0][0] if self._seen else 0.0


# --- the lake ----------------------------------------------------------------------------------
TABLES = {"bronze": "bronze/game_events", "silver": "silver/game_events",
          "late": "silver/late_events", "dead_letter": "silver/dead_letter"}
COUNTED = ["silver_query_id", "batch_id", "rows_in", "inserted_this_attempt",
           "late_inserted_this_attempt", "keyless_rows", "rejected_rows", "excluded_total",
           "reject_counts"]


class Lake:
    """Rows per table, where the rows of each batch went, and what is open in the dead letters."""

    name = "lake"

    def __init__(self, lake: Path) -> None:
        self._batches: dict[tuple[str, int], dict[str, Any]] = {}
        self._refused: set[str] = set()
        self._resolved: set[str] = set()
        self.tails = {t: DeltaTail(lake / p, self._dead_letters if t == "dead_letter" else None)
                      for t, p in TABLES.items()}
        self.control = DeltaTail(lake / "_control/silver_batches", self._control)
        self.resolutions = DeltaTail(lake / "_control/dlq_resolutions", self._resolutions)

    def _control(self, file: Path) -> None:
        for r in read_rows(file, COUNTED):
            self._batches[(r["silver_query_id"], r["batch_id"])] = r

    def _dead_letters(self, file: Path) -> None:
        self._refused |= {r["dlq_key"] for r in read_rows(file, ["dlq_key"])}

    def _resolutions(self, file: Path) -> None:
        self._resolved |= {r["dlq_key"] for r in read_rows(file, ["dlq_key"])}

    def collect(self) -> Iterator[Metric]:
        for tail in (*self.tails.values(), self.control, self.resolutions):
            tail.advance()
        yield gauge("table_rows", "Rows of this table",
                    {(t,): tail.rows for t, tail in self.tails.items()}, ("table",))
        yield gauge("dlq_open_rows", "Refused messages that no replay has settled",
                    len(self._refused - self._resolved))
        totals = dict.fromkeys(("on_time", "late", "rejected", "seen_before"), 0)
        reasons: dict[tuple[str, ...], float] = {}
        for b in self._batches.values():
            # A batch from before Phase 3 has no gate counters: what it left out had no usable id.
            old = b["rejected_rows"] is None
            parts = {"on_time": b["inserted_this_attempt"] or 0,
                     "late": b["late_inserted_this_attempt"] or 0,
                     "rejected": b["excluded_total"] if old else b["keyless_rows"]
                     + b["rejected_rows"]}
            for k, n in parts.items():
                totals[k] += n or 0
            totals["seen_before"] += (b["rows_in"] or 0) - sum(n or 0 for n in parts.values())
            for reason, n in dict(b["reject_counts"] or {}).items():
                reasons[(reason,)] = reasons.get((reason,), 0) + n
        yield counter("rows", "Rows that silver has read, by what became of them. seen_before: a "
                      "copy of a known event, or written already by a try that was killed",
                      {(k,): n for k, n in totals.items()}, ("outcome",))
        yield counter("rejected", "Rows that the quality gates refused, by the first reason",
                      reasons, ("reason",))


@dataclass
class GoldRuns:
    """Gold's own list of runs."""

    lake: Path
    clock: Any = time.time
    name: str = "gold"
    finished: dict[int, float] = field(default_factory=dict)
    _tail: DeltaTail | None = None

    def _runs(self, file: Path) -> None:
        for r in read_rows(file, ["run_id", "phase", "recorded_at"]):
            if r["phase"] == "completed":
                self.finished[int(r["run_id"])] = utc(r["recorded_at"])

    def collect(self) -> Iterator[Metric]:
        if self._tail is None:
            self._tail = DeltaTail(self.lake / "gold/_runs", self._runs)
        self._tail.advance()
        if self.finished:
            newest = max(self.finished)
            yield gauge("gold_run_id", "Gold's newest finished run", {("lake",): newest},
                        ("where",))
            yield gauge("gold_age_seconds", "Since when that run is finished",
                        float(self.clock()) - self.finished[newest])


# --- the warehouse -----------------------------------------------------------------------------
STATUS = "select build_id, load_id, released, gold_run_id from ops.status"
BUILDS = "select build_id, extract(epoch from built_at - started_at) from ops.builds " \
         "where built_at is not null order by build_id desc limit 20"
RELEASED = "select max(gold_run_id), (select extract(epoch from started_at) from ops.builds " \
           "order by build_id desc limit 1) from ops.releases"


class Warehouse:
    """The ops tables, through a login that may only read marts and ops. No player's id leaves the
    database: flags are only counted."""

    name = "warehouse"

    def __init__(self, connect: Mapping[str, Any], gold: GoldRuns, clock: Any = time.time) -> None:
        self._gold, self._clock = gold, clock
        self._connect: dict[str, Any] = {
            **connect, "connect_timeout": 3, "autocommit": True,
            "application_name": "valkyrie-exporter",
            "options": "-c statement_timeout=3000 -c lock_timeout=1000 "
                       "-c default_transaction_read_only=on"}

    def collect(self) -> Iterator[Metric]:
        up = "1: Postgres answers"
        try:
            with psycopg.connect(**self._connect) as conn:
                numbers = list(self._numbers(conn))
        except psycopg.OperationalError as exc:
            yield gauge("warehouse_up", up, 0)
            raise SourceError(f"Postgres: {str(exc).splitlines()[0]}") from exc
        except psycopg.Error as exc:
            yield gauge("warehouse_up", up, 1)           # it answers, but not this question
            raise SourceError(f"Postgres: {str(exc).splitlines()[0]}") from exc
        yield gauge("warehouse_up", up, 1)
        yield from numbers

    def _numbers(self, conn: psycopg.Connection[Any]) -> Iterator[Metric]:
        row = conn.execute(STATUS).fetchone()
        if row is None:                                   # no build yet: nothing to say
            return
        build_id, load_id, released, _ = row
        newest_released, build_started = conn.execute(RELEASED).fetchone() or (None, None)
        yield gauge("warehouse_released", "1: the marts hold a released build", released)
        yield gauge("warehouse_load_id", "The load that the marts were built from", load_id)
        yield gauge("warehouse_build_id", "Number of the newest build", build_id)
        if newest_released is not None:
            yield gauge("gold_run_id", "The newest gold run that was released",
                        {("released",): newest_released}, ("where",))
        waiting = [t for run, t in self._gold.finished.items() if run > (newest_released or 0)]
        if not released and build_started is not None:
            waiting.append(float(build_started))          # the marts are being changed since then
        yield gauge("warehouse_unreleased_seconds", "Since when a finished gold run, or a build "
                    "that was begun, waits for its release; 0: all is released",
                    max(0.0, float(self._clock()) - min(waiting)) if waiting else 0.0)
        yield gauge("build_seconds", "Duration of dbt's last 20 finished builds",
                    {(str(b),): s for b, s in conn.execute(BUILDS).fetchall()}, ("build",))
        there = conn.execute("select to_regclass('marts.player_flags') is not null and "
                             "to_regclass('ops.flag_changes') is not null").fetchone()
        if there and there[0]:
            flagged, changes = conn.execute(
                "select (select count(*) from marts.player_flags where flagged), "
                "(select count(*) from ops.flag_changes)").fetchone() or (0, 0)
            yield gauge("warehouse_flagged_players", "Players with a flag now. A flag is a hint",
                        flagged)
            yield counter("warehouse_flag_changes", "Flags that came or went, in all releases",
                          {(): changes})


# --- the laptop --------------------------------------------------------------------------------
HOST_GAUGES = {
    "container_memory_bytes": ("Memory of this container", ("name", "kind")),
    "container_oom_killed": ("1: the kernel ended it for its memory", ("name",)),
    "expected": ("1: somebody started it and did not stop it", ("what",)),
    "up": ("1: it runs", ("what",)),
    "airflow_healthy": ("1: Airflow's own page says healthy", ("part",)),
    "airflow_memory_bytes": ("Memory of Airflow with all its steps", ()),
    "lease_age_seconds": ("Age of this lease", ("lease",)),
    "lease_owner_alive": ("1: whoever took it is alive", ("lease",)),
    "disk_free_bytes": ("Free room", ("disk",)),
    "verify_passed": ("Verdict of the newest make verify", ()),
    "verify_age_seconds": ("Age of that verdict", ())}
HOST_COUNTERS = {"airflow_restarts": ("Starts by systemd after a part had ended", ("part",))}


@dataclass
class Host:
    """What cannot be seen from inside a container. `monitoring/sampler.py` runs on the laptop and
    writes one file; a file that is older than a minute says nothing any more."""

    file: Path
    clock: Any = time.time
    max_age_s: float = 60.0
    name: str = "host"

    def collect(self) -> Iterator[Metric]:
        sample = read_json(self.file)
        age = float(self.clock()) - float(sample.get("at", 0))
        if age > self.max_age_s:
            raise SourceError(f"the sampler's last word is {age:.0f} s old")
        numbers = sample.get("numbers")
        if not isinstance(numbers, dict):
            raise SourceError("the sampler's file has another shape")
        for known, make in ((HOST_GAUGES, gauge), (HOST_COUNTERS, counter)):
            for name, (text, labels) in known.items():
                if name in numbers:
                    yield make(name, text, {tuple(k): v for k, v in numbers[name]}, labels)


__all__ = ["DeltaLogError", "GoldRuns", "Host", "Job", "Kafka", "Lake", "SourceError", "Warehouse"]
