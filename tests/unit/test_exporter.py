"""The exporter's numbers (Phase 8, slice 8.1), on small Delta tables made here."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from common.delta_log import DeltaLogError
from monitoring.exporter import sources
from monitoring.exporter.collect import Collector
from monitoring.exporter.delta_tail import DeltaTail

NOW = 1_800_000_000.0


class Table:
    """Writes commits as Delta does: one JSON file per version, one parquet file per add."""

    def __init__(self, path: Path) -> None:
        self.path, self.version = path, 0
        (path / "_delta_log").mkdir(parents=True)

    def commit(self, rows: list[dict[str, Any]] | None = None, *, remove: tuple[str, ...] = (),
               change: bool = True, batch: int | None = None, deleted: int = 0) -> str:
        name = f"part-{self.version}.parquet"
        actions: list[dict[str, Any]] = [{"commitInfo": {"timestamp": 1000 + self.version}}]
        if batch is not None:
            actions.append({"txn": {"appId": "q", "version": batch}})
        actions += [{"remove": {"path": r}} for r in remove]
        if rows is not None:
            pq.write_table(pa.Table.from_pylist(rows), self.path / name)
            stats = json.dumps({"numRecords": len(rows)})
            add = {"path": name, "dataChange": change, "stats": stats}
            actions.append({"add": add | ({"deletionVector": {"cardinality": deleted}}
                                          if deleted else {})})
        (self.path / "_delta_log" / f"{self.version:020d}.json").write_text(
            "\n".join(map(json.dumps, actions)))
        self.version += 1
        return name


def numbers(source: Any) -> dict[Any, float]:
    """{name or (name, label values...): number}"""
    return {(s.name.removeprefix("valkyrie_"), *s.labels.values()) if s.labels
            else s.name.removeprefix("valkyrie_"): s.value
            for m in source.collect() for s in m.samples if not s.name.endswith("_created")}


# --- following a log ----------------------------------------------------------------------------
def test_tail_counts_live_rows_and_reads_each_commit_once(tmp_path, monkeypatch):
    table = Table(tmp_path / "t")
    first = table.commit([{"a": 1}, {"a": 2}])
    table.commit([{"a": 3}])
    seen: list[str] = []
    tail = DeltaTail(table.path, lambda f: seen.append(f.name))
    tail.advance()
    assert (tail.version, tail.rows, tail.committed_ms) == (1, 3, 1001)
    table.commit([{"a": 1}, {"a": 2}, {"a": 9}], remove=(first,), deleted=1)
    read: list[int] = []
    from monitoring.exporter import delta_tail
    real = delta_tail.read_commit
    monkeypatch.setattr(delta_tail, "read_commit", lambda t, v: read.append(v) or real(t, v))
    tail.advance()
    tail.advance()
    assert (tail.rows, read, seen) == (3, [2], ["part-0.parquet", "part-1.parquet",
                                                "part-2.parquet"])


def test_tail_does_not_read_a_compaction_as_new_data(tmp_path):
    table = Table(tmp_path / "t")
    one, two = table.commit([{"a": 1}]), table.commit([{"a": 2}])
    table.commit([{"a": 1}, {"a": 2}], remove=(one, two), change=False)
    seen: list[str] = []
    tail = DeltaTail(table.path, lambda f: seen.append(f.name))
    tail.advance()
    assert tail.rows == 2 and seen == [one, two]


def test_tail_says_so_when_it_cannot_count(tmp_path):
    table = Table(tmp_path / "t")
    log = table.path / "_delta_log"
    assert DeltaTail(tmp_path / "none").version is None
    table.commit([{"a": 1}])
    table.commit([{"a": 1}])
    tail = DeltaTail(table.path)
    tail.advance()
    half = log / f"{2:020d}.json"
    half.write_text('{"add": {"path": "x", "sta')            # the writer is not done yet
    with pytest.raises(DeltaLogError, match="not whole"):
        tail.advance()
    assert tail.rows == 2                                    # nothing of it is remembered
    half.write_text('{"add": {"path": "x", "dataChange": false}}')
    with pytest.raises(DeltaLogError, match="without its row count"):
        tail.advance()
    half.unlink()
    (log / f"{3:020d}.json").write_text("{}")
    with pytest.raises(DeltaLogError, match="missing"):
        tail.advance()
    for f in log.iterdir():
        f.unlink()
    with pytest.raises(DeltaLogError, match="made again"):
        tail.advance()


# --- Kafka --------------------------------------------------------------------------------------
class FakeBroker:
    """Consumer and admin client in one."""

    def __init__(self) -> None:
        self.silent = False

    def list_topics(self, topic: str, timeout: float) -> Any:
        if self.silent:
            raise sources.KafkaException("no broker")
        parts = SimpleNamespace(error=None, partitions={0: None, 1: None})
        return SimpleNamespace(topics={topic: parts})

    def get_watermark_offsets(self, where: Any, timeout: float) -> tuple[int, int]:
        return 0, 10 + where.partition

    def describe_topics(self, topics: Any, request_timeout: float) -> Any:
        answer = SimpleNamespace(topic_id="F/rleh6QQ+G9C3/3+lxn9w")
        return {"t": SimpleNamespace(result=lambda timeout: answer)}


def test_kafka_an_old_answer_is_no_answer():
    source = sources.Kafka("127.0.0.1:1", "t")
    broker = source._consumer = source._admin = FakeBroker()
    assert numbers(source) == {("kafka_end_offset", "0"): 10, ("kafka_end_offset", "1"): 11}
    assert (source.ends, source.topic_id) == ({0: 10, 1: 11}, "F_rleh6QQ-G9C3_3-lxn9w")
    broker.silent = True
    with pytest.raises(sources.SourceError, match="does not answer"):
        numbers(source)
    assert source.ends is None and source.topic_id is None


# --- the job: lag and the freshness number ------------------------------------------------------
class FakeKafka:
    def __init__(self) -> None:
        self.ends: dict[int, int] | None = {0: 10, 1: 5}
        self.topic_id: str | None = "T"


def status(folder: Path, query: str, end: dict[str, Any], batch: int = 7, run: str = "r1",
           history: list[dict[str, Any]] | None = None, topic: str = "T") -> None:
    last = {"batch_id": batch, "run_id": run, "num_input_rows": 3, "trigger_ms": 1500,
            "end_offset": end}
    folder.mkdir(exist_ok=True)
    (folder / f"{query}.json").write_text(json.dumps(
        {"last_batch": last, "history": history or [last], "topic_id": topic,
         "updated_at": "2027-01-15T08:00:00Z"}))


@pytest.fixture
def job(tmp_path):
    bronze = Table(tmp_path / "bronze")
    bronze.commit([{"a": 1}], batch=6)
    bronze.commit([{"a": 2}], batch=7)
    old = {"batch_id": 6, "end_offset": {"game-events": {"0": 8, "1": 5}}}
    new = {"batch_id": 7, "end_offset": {"game-events": {"0": 10, "1": 5}}}
    status(tmp_path / "s", "bronze", new["end_offset"], history=[old, new])
    status(tmp_path / "s", "silver", {"reservoir_version": 2, "index": -1})
    clock = [NOW]
    kafka = FakeKafka()
    return sources.Job(tmp_path / "s", bronze.path, kafka, lambda: clock[0]), kafka, clock, tmp_path


def test_job_at_rest(job):
    source, _, clock, _ = job
    clock[0] += 500
    got = numbers(source)
    assert (got["bronze_lag_messages"], got["silver_lag_versions"]) == (0, 0)
    assert (got["oldest_waiting_seconds"], got["topic_id_match"]) == (0, 1)
    assert (got[("bronze_offset", "0")], got[("batch_seconds", "silver")]) == (10, 1.5)
    assert got["job_run_changes_total"] == 0


def test_job_waiting_counts_from_the_first_scrape_that_saw_it(job):
    source, kafka, clock, folder = job
    numbers(source)
    kafka.ends = {0: 12, 1: 5}
    clock[0] += 15
    got = numbers(source)
    assert (got["bronze_lag_messages"], got["oldest_waiting_seconds"]) == (2, 0)
    clock[0] += 100
    kafka.ends = {0: 20, 1: 5}                          # more comes in: the oldest one still waits
    assert numbers(source)["oldest_waiting_seconds"] == 100
    status(folder / "s", "bronze", {"game-events": {"0": 12, "1": 5}}, batch=8)
    clock[0] += 5                                       # the first are read, the newer ones not
    assert numbers(source)["oldest_waiting_seconds"] == 5


def test_job_silver_behind_bronze_is_waiting_too(job):
    """Bronze has read everything. Silver has read bronze's version 0 only: offset 8 of 10."""
    source, _, clock, folder = job
    status(folder / "s", "silver", {"reservoir_version": 1, "index": -1})
    numbers(source)
    clock[0] += 60
    got = numbers(source)
    assert (got["silver_lag_versions"], got["bronze_lag_messages"]) == (1, 0)
    assert got["oldest_waiting_seconds"] == 60


def test_job_half_read_version_is_not_read(job):
    """`index` 3 of version 1: silver is inside this commit of bronze, so it is not through."""
    source, _, _, folder = job
    status(folder / "s", "silver", {"reservoir_version": 1, "index": 3})
    assert numbers(source)["silver_lag_versions"] == 0
    status(folder / "s", "silver", {"reservoir_version": 0, "index": -1})
    assert numbers(source)["silver_lag_versions"] == 2


def test_job_without_kafka_the_lag_is_unknown_and_not_zero(job):
    source, kafka, _, _ = job
    kafka.ends = kafka.topic_id = None
    got = numbers(source)
    assert "bronze_lag_messages" not in got and "oldest_waiting_seconds" not in got
    assert got[("batch_id", "bronze")] == 7


def test_job_sees_a_restart_and_another_topic(job):
    source, kafka, _, folder = job
    numbers(source)
    status(folder / "s", "bronze", {"game-events": {"0": 10, "1": 5}}, run="r2")
    kafka.topic_id = "U"
    got = numbers(source)
    assert (got["job_run_changes_total"], got["topic_id_match"]) == (1, 0)
    assert numbers(source)["job_run_changes_total"] == 1


@pytest.mark.parametrize("text", ["", "{", "[]", '{"last_batch": {}}'])
def test_job_unreadable_status_is_an_error(job, text):
    source, _, _, folder = job
    (folder / "s" / "silver.json").write_text(text)
    with pytest.raises(sources.SourceError):
        numbers(source)


# --- the lake -----------------------------------------------------------------------------------
def control(batch: int, **values: Any) -> dict[str, Any]:
    row = dict.fromkeys(("inserted_this_attempt", "late_inserted_this_attempt", "excluded_total",
                         "keyless_rows", "rejected_rows"), 0)
    return row | {"silver_query_id": "q", "batch_id": batch, "rows_in": 0,
                  "reject_counts": []} | values


COUNTS = pa.map_(pa.string(), pa.int64())


def lake_with(tmp_path: Path, *batches: dict[str, Any]) -> tuple[sources.Lake, dict[str, Table]]:
    tables = {t: Table(tmp_path / p) for t, p in sources.TABLES.items()}
    tables["control"] = Table(tmp_path / "_control/silver_batches")
    tables["resolutions"] = Table(tmp_path / "_control/dlq_resolutions")
    for b in batches:
        name = tables["control"].commit([dict(b, reject_counts=None)])
        file = tables["control"].path / name
        old = pq.read_table(file).drop(["reject_counts"])
        pq.write_table(old.append_column("reject_counts", pa.array([b["reject_counts"]], COUNTS)),
                       file)
    return sources.Lake(tmp_path), tables


def test_lake_every_row_goes_somewhere(tmp_path):
    lake, tables = lake_with(
        tmp_path,
        control(0, rows_in=10, inserted_this_attempt=7, excluded_total=1, rejected_rows=None,
                keyless_rows=None, reject_counts=None),                  # from before the gates
        control(1, rows_in=20, inserted_this_attempt=9, late_inserted_this_attempt=4,
                rejected_rows=3, keyless_rows=2, reject_counts=[("bad_enum", 4), ("not_json", 1)]))
    tables["silver"].commit([{"a": i} for i in range(16)])
    got = numbers(lake)
    outcomes = {k[1]: v for k, v in got.items() if k[0] == "rows_total"}
    assert outcomes == {"on_time": 16, "late": 4, "rejected": 6, "seen_before": 4}
    assert sum(outcomes.values()) == 30
    assert got[("rejected_total", "bad_enum")] == 4 and got[("table_rows", "silver")] == 16


def test_lake_a_batch_that_is_there_twice_counts_once(tmp_path):
    batch = control(1, rows_in=5, inserted_this_attempt=5)
    lake, _ = lake_with(tmp_path, batch, batch)
    assert numbers(lake)[("rows_total", "on_time")] == 5


def test_lake_open_dead_letters(tmp_path):
    lake, tables = lake_with(tmp_path)
    tables["dead_letter"].commit([{"dlq_key": k} for k in "abc"])
    assert numbers(lake)["dlq_open_rows"] == 3
    tables["resolutions"].commit([{"dlq_key": k} for k in "ab"])
    tables["resolutions"].commit([{"dlq_key": "b"}])                     # settled twice is settled
    assert numbers(lake)["dlq_open_rows"] == 1


# --- gold and the warehouse ---------------------------------------------------------------------
def gold_runs(tmp_path: Path, *ages: float) -> sources.GoldRuns:
    runs = Table(tmp_path / "gold/_runs")
    for i, age in enumerate(ages, 1):
        at = datetime.fromtimestamp(NOW - age, UTC).replace(tzinfo=None)
        runs.commit([{"run_id": i, "phase": "intent", "recorded_at": at}])
        runs.commit([{"run_id": i, "phase": "completed", "recorded_at": at}])
    return sources.GoldRuns(tmp_path, lambda: NOW)


def test_gold_newest_finished_run(tmp_path):
    source = gold_runs(tmp_path, 900, 300)
    log = Table.__new__(Table)                          # a third run has begun, and is not finished
    log.path, log.version = tmp_path / "gold/_runs", 4
    log.commit([{"run_id": 3, "phase": "intent",
                 "recorded_at": datetime.fromtimestamp(NOW, UTC).replace(tzinfo=None)}])
    got = numbers(source)
    assert (got[("gold_run_id", "lake")], got["gold_age_seconds"]) == (2, 300)


class FakeCursor:
    def __init__(self, row: Any) -> None:
        self.row = row

    def fetchone(self) -> Any:
        return self.row

    def fetchall(self) -> Any:
        return self.row


class FakePostgres:
    """Answers by a word of the question."""

    def __init__(self, **answers: Any) -> None:
        self.answers = answers

    def execute(self, question: str) -> FakeCursor:
        for word, row in self.answers.items():
            if word in question:
                return FakeCursor(row)
        raise AssertionError(question)


def warehouse(gold: sources.GoldRuns, **answers: Any) -> dict[Any, float]:
    source = sources.Warehouse({}, gold, lambda: NOW)
    numbers(gold)
    base = {"built_at": [(4, 12.5), (3, 9.5)], "to_regclass": (True,), "player_flags": (5, 8)}
    return {k: v for m in source._numbers(FakePostgres(**(answers | base)))
            for s in m.samples if not s.name.endswith("_created")
            for k, v in [((s.name.removeprefix("valkyrie_"), *s.labels.values()), s.value)]}


def test_warehouse_all_released(tmp_path):
    got = warehouse(gold_runs(tmp_path, 900, 300),
                    **{"ops.status": (4, 9, True, 2), "ops.releases": (2, NOW - 200)})
    assert got[("warehouse_unreleased_seconds",)] == 0
    assert got[("warehouse_released",)] == 1 and got[("gold_run_id", "released")] == 2
    assert (got[("build_seconds", "4")], got[("build_seconds", "3")]) == (12.5, 9.5)
    assert (got[("warehouse_flagged_players",)], got[("warehouse_flag_changes_total",)]) == (5, 8)


def test_warehouse_counts_from_the_oldest_run_that_waits(tmp_path):
    got = warehouse(gold_runs(tmp_path, 900, 600, 300),
                    **{"ops.status": (4, 9, True, 1), "ops.releases": (1, NOW - 800)})
    assert got[("warehouse_unreleased_seconds",)] == 600


def test_warehouse_a_build_that_was_never_released_waits_too(tmp_path):
    """The newest gold run was released once, then a second build of it broke the marts."""
    got = warehouse(gold_runs(tmp_path, 900),
                    **{"ops.status": (5, 9, False, None), "ops.releases": (1, NOW - 400)})
    assert (got[("warehouse_released",)], got[("warehouse_unreleased_seconds",)]) == (0, 400)


def test_warehouse_down_is_said_and_is_an_error(tmp_path):
    source = sources.Warehouse({"host": "127.0.0.1", "port": 1, "user": "x", "dbname": "x",
                                "password": "x"}, gold_runs(tmp_path))
    said = source.collect()
    assert next(said).samples[0].value == 0
    with pytest.raises(sources.SourceError, match="Postgres"):
        next(said)


# --- the laptop's file, and the collector -------------------------------------------------------
def host(tmp_path: Path, content: Any) -> sources.Host:
    (tmp_path / "host.json").write_text(json.dumps(content))
    return sources.Host(tmp_path / "host.json", lambda: NOW)


def test_host_file(tmp_path):
    got = numbers(host(tmp_path, {"at": NOW - 59, "numbers": {
        "up": [[["job"], 1]], "airflow_restarts": [[["scheduler"], 2]],
        "airflow_memory_bytes": [[[], 7]], "something_new": [[[], 1]]}}))
    assert got == {("up", "job"): 1, ("airflow_restarts_total", "scheduler"): 2,
                   "airflow_memory_bytes": 7}


@pytest.mark.parametrize("content", [{"at": NOW - 61, "numbers": {}}, {"numbers": {}},
                                     {"at": NOW, "numbers": None}])
def test_host_file_that_is_old_or_odd_says_nothing(tmp_path, content):
    with pytest.raises(sources.SourceError):
        numbers(host(tmp_path, content))


class Fake:
    def __init__(self, name: str, *metrics: Any) -> None:
        self.name, self.metrics = name, metrics

    def collect(self):
        for m in self.metrics:
            if isinstance(m, Exception):
                raise m
            yield m


def test_collector_one_broken_source_does_not_silence_the_others():
    run = sources.gauge("gold_run_id", "x", {("lake",): 3}, ("where",))
    released = sources.gauge("gold_run_id", "x", {("released",): 2}, ("where",))
    made = Collector([Fake("a", run), Fake("b", sources.SourceError("no")),
                      Fake("c", KeyError("k")), Fake("d", released, DeltaLogError("gap"))])
    families = list(made.collect())
    names = [f.name for f in families]
    assert len(names) == len(set(names))            # one family per name, or Prometheus refuses
    got = {(s.name, *s.labels.values()): s.value for f in families for s in f.samples}
    assert [got[("valkyrie_source_up", s)] for s in "abcd"] == [1, 0, 0, 0]
    assert got[("valkyrie_gold_run_id", "lake")] == 3
    assert got[("valkyrie_gold_run_id", "released")] == 2


def test_collector_says_a_failure_once(caplog):
    source = Fake("a", sources.SourceError("Postgres: down 1"))
    made = Collector([source])
    with caplog.at_level("INFO"):
        list(made.collect())
        source.metrics = (sources.SourceError("Postgres: down 2"),)
        list(made.collect())
        source.metrics = ()
        list(made.collect())
    assert [r.getMessage() for r in caplog.records] == ["source a: Postgres: down 1",
                                                        "source a: well again"]
