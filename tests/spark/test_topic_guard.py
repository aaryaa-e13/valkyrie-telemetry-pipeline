"""The topic-ID check inside a real JVM and a real checkpoint folder (slice 8b, D4.9).

Kafka itself is not here (these tests run without the broker): `make smoke-recreate` checks a
recreated topic live. Pinned here is what the check relies on: it runs before bronze's table is
touched, Spark accepts a checkpoint folder that holds our file, and one try against a dead port
ends in time with the error that the wait tries again on.
"""

from __future__ import annotations

import json
import time
from functools import partial
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from common.delta_log import current_version  # noqa: E402
from streaming import known_schemas  # noqa: E402
from streaming import topic_guard as tg  # noqa: E402
from streaming.bronze import prepare_bronze, topic_check  # noqa: E402
from streaming.config import BronzeJobConfig  # noqa: E402
from streaming.progress import ProgressLogger  # noqa: E402
from streaming.start_guard import BronzeStartupError, read_checkpoint_state  # noqa: E402

KAFKA_SCHEMA = (
    "key binary, value binary, topic string, partition int, offset long, timestamp timestamp")
ID, OTHER = "F_rleh6QQ-G9C3_3-lxn9w", "AAAAAAAAAAAAAAAAAAAAAQ"


def _cfg(tmp_path: Path, **kw: Any) -> BronzeJobConfig:
    return BronzeJobConfig(table_path=str(tmp_path / "bronze"),
                           checkpoint_path=str(tmp_path / "cp"),
                           status_path=str(tmp_path / "status.json"), **kw)


def _check(cfg: BronzeJobConfig, topic_id: str) -> Any:
    def check(mode: str) -> None:
        tg.check_topic_id(cfg.checkpoint_path, cfg.topic, lambda _s: topic_id, lambda: False,
                          resuming=mode == "resume")
    return check


def test_a_refused_topic_leaves_no_table_behind(spark: SparkSession, tmp_path: Path) -> None:
    cfg = _cfg(tmp_path)
    tg.store(Path(cfg.checkpoint_path) / tg.FILE_NAME, cfg.topic, ID)
    empty = spark.createDataFrame([], KAFKA_SCHEMA)
    with pytest.raises(BronzeStartupError, match="WHAT TO DO NEXT"):
        prepare_bronze(spark, cfg, empty, _check(cfg, OTHER))
    assert current_version(cfg.table_path) is None
    assert prepare_bronze(spark, cfg, empty, _check(cfg, ID)) == "fresh"
    assert current_version(cfg.table_path) == 0


def test_a_first_start_without_the_registry_writes_nothing_at_all(
        spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The registry is asked before the topic's ID is stored (D5.4). Port 9: nobody answers."""
    cfg = _cfg(tmp_path, registry_url="http://127.0.0.1:9")
    monkeypatch.setattr(known_schemas, "ask", partial(known_schemas.ask, limit_s=0.0))
    empty = spark.createDataFrame([], KAFKA_SCHEMA)
    with pytest.raises(BronzeStartupError, match="holds no schema yet"):
        prepare_bronze(spark, cfg, empty, _check(cfg, ID))
    assert [p for p in tmp_path.rglob("*")] == []
    # Without an address nobody is asked: a topic with JSON only.
    assert prepare_bronze(spark, _cfg(tmp_path), empty, _check(cfg, ID)) == "fresh"


def test_a_stream_starts_and_resumes_beside_the_file(spark: SparkSession, tmp_path: Path) -> None:
    """Our file lies in Spark's checkpoint folder from before the first start: Spark must accept
    the folder, never touch the file, and resume from it."""
    cfg = _cfg(tmp_path)
    f = Path(cfg.checkpoint_path) / tg.FILE_NAME
    tg.store(f, cfg.topic, ID)
    before, src = f.read_bytes(), tmp_path / "src"
    src.mkdir()

    def run_once(batch: int) -> None:
        spark.createDataFrame([(batch,)], "n int").write.json(str(src / f"b{batch}"))
        q = (spark.readStream.schema("n int").option("recursiveFileLookup", "true")
             .json(str(src)).writeStream.format("delta")
             .option("checkpointLocation", cfg.checkpoint_path)
             .trigger(availableNow=True).start(cfg.table_path))
        q.awaitTermination(120)
        assert q.exception() is None

    run_once(0)
    first = read_checkpoint_state(cfg.checkpoint_path)
    run_once(1)
    second = read_checkpoint_state(cfg.checkpoint_path)
    assert first.query_id == second.query_id and (first.last_committed,
                                                  second.last_committed) == (0, 1)
    assert spark.read.format("delta").load(cfg.table_path).count() == 2
    assert f.read_bytes() == before and tg.read_stored(f) == ID


@pytest.mark.parametrize("bootstrap", ["localhost:1", "no-such-host.invalid:29092"],
                         ids=["dead port", "name that does not resolve"])
def test_one_try_against_a_dead_kafka_ends_in_time(spark: SparkSession, bootstrap: str) -> None:
    """The second one is what a stopped Kafka container looks like in the compose network."""
    t0 = time.monotonic()
    with pytest.raises(tg.TopicReadError):
        tg.read_from_kafka(spark, bootstrap, "game-events", 3.0)
    assert time.monotonic() - t0 < 10.0


def test_the_jobs_own_check_gives_up_in_time_and_writes_nothing(spark: SparkSession,
                                                                tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, bootstrap_servers="localhost:1")
    read = partial(tg.read_from_kafka, spark, cfg.bootstrap_servers, cfg.topic)
    t0 = time.monotonic()
    with pytest.raises(tg.TopicIdUnavailable):
        tg.check_topic_id(cfg.checkpoint_path, cfg.topic, read, lambda: False, resuming=False,
                          limit_s=6.0, try_s=2.0)
    assert time.monotonic() - t0 < 12.0
    stops = iter([False, True, True])
    with pytest.raises(tg.StopDuringWait):          # the check that the job itself builds
        topic_check(spark, cfg, ProgressLogger({}), lambda: next(stops))("fresh")
    assert not Path(cfg.checkpoint_path).exists()


def test_the_listener_writes_the_id_into_the_status_file(spark: SparkSession,
                                                        tmp_path: Path) -> None:
    """The listener is made before the check knows the ID, as in the job. (A Delta source: there
    is no Kafka here, and Spark's test sources have no offsets that a status file can hold.)"""
    cfg, src = _cfg(tmp_path), str(tmp_path / "src")
    spark.range(3).write.format("delta").save(src)
    listener = ProgressLogger({"bronze": cfg.status_path})
    spark.streams.addListener(listener)
    listener.set_topic_id("bronze", ID)
    try:
        q = (spark.readStream.format("delta").load(src).writeStream.queryName("bronze")
             .format("noop").option("checkpointLocation", str(tmp_path / "src_cp"))
             .trigger(availableNow=True).start())
        q.awaitTermination(60)
        deadline = time.monotonic() + 15             # the listener's call comes a moment later
        while not Path(cfg.status_path).exists() and time.monotonic() < deadline:
            time.sleep(0.2)
    finally:
        spark.streams.removeListener(listener)
    status = json.loads(Path(cfg.status_path).read_text(encoding="utf-8"))
    assert status["topic_id"] == ID and status["query_name"] == "bronze"
