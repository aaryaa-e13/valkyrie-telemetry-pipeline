"""Phase 5 (D5.7): 1,500 odd messages from a fixed seed go through the job's own code.

Runs inside the Spark image (make test-spark SPARK_TESTS=tests/spark/test_odd_messages.py). JSON and
Avro, strange texts in every field, two events in one message, broken JSON, copies: bronze and
silver in two starts (a start reads Delta's log, which holds texts from the events), then gold.
Every message must end in exactly one place and nothing may be there twice. Verify's own reader
says where; the job's code decides.
"""

from __future__ import annotations

import json
import random
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, NamedTuple

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from common import avro_wire  # noqa: E402
from streaming import gold as gd  # noqa: E402
from streaming import known_schemas as ks  # noqa: E402
from streaming import oracle_gates as og  # noqa: E402
from streaming import verify_manifest as vm  # noqa: E402
from streaming.bronze import prepare_bronze, start_bronze_query  # noqa: E402
from streaming.config import BronzeJobConfig, GoldJobConfig, SilverJobConfig  # noqa: E402
from streaming.dlq import KEY_KIND_ID  # noqa: E402
from tests.gates_corpus import T0, ev, odd_json, raw, strange_events  # noqa: E402
from tests.spark.dlq_helpers import KAFKA_SCHEMA, TOPIC, _cfg, _load  # noqa: E402
from tests.spark.test_avro import SCHEMAS, avro  # noqa: E402
from tests.spark.test_dlq_oracle import _run_stream  # noqa: E402

SEED, N = 20261225, 1500
LAST = "\U0010ffff\u2028\x85\u2029"          # the largest text of its file: Delta's log holds it


def messages() -> list[bytes]:
    """N messages; the second half is what the second start finds."""
    rnd = random.Random(SEED)
    out: list[bytes] = []
    for e in strange_events(SEED, 1100):
        if e["event_time"] is not None and rnd.random() < 0.35:
            out.append(avro({k: v for k, v in e.items() if v is not None or k != "assists"},
                            1 if e["schema_version"] == 1 else 9))
        else:
            out.append(json.dumps(e, ensure_ascii=rnd.random() < 0.5).encode())
    out += [t.encode("utf-8", "surrogatepass") for t in odd_json(SEED, 250)]
    out += [avro(ev(f"cut-{i}"))[:-rnd.randint(1, 9)] for i in range(20)]
    out += [b"", b"\xff\xfe", raw(ev("bytes")).replace(b"it_stormglass", b"it_\xff\xc3")]
    out += [rnd.choice(out[:1100]) for _ in range(N - 2 - len(out))]                    # copies
    rnd.shuffle(out)
    for half, i in ((N // 2 - 1, 1), (N - 2, 2)):
        out.insert(half, raw(ev(f"last-{i}{LAST}", match_id=LAST + str(i))))
    assert len(out) == N
    return out


class Lake(NamedTuple):
    silver: SilverJobConfig
    accepted: list[dict[str, Any]]
    dead: list[dict[str, Any]]
    resolved: set[str]
    bronze: list[dict[str, Any]]


def run(spark: SparkSession, root: Path, values: list[bytes]) -> Lake:
    """Two starts of bronze and silver, each with the job's own checks."""
    now = datetime.now(UTC).replace(microsecond=0)
    src, cfg = root / "src", _cfg(root, rules_version=3)
    bcfg = BronzeJobConfig(table_path=cfg.bronze_path, checkpoint_path=str(root / "cp_bronze"),
                           status_path="", registry_url="")
    ks.store(Path(bcfg.checkpoint_path) / ks.FILE_NAME, f"{TOPIC}-value", {
        n: ks.Known(n, avro_wire.fingerprint(s), s, (now - timedelta(days=1)).isoformat())
        for n, s in SCHEMAS.items()})
    half = len(values) // 2
    for first in (0, half):
        spark.createDataFrame([(b"m-1", v, TOPIC, 0, first + i, now) for i, v in
                               enumerate(values[first:first + half])], KAFKA_SCHEMA) \
            .coalesce(1).write.mode("append").parquet(str(src))
        stream = spark.readStream.schema(KAFKA_SCHEMA).parquet(str(src))
        assert prepare_bronze(spark, bcfg, stream) == ("resume" if first else "fresh")
        q = start_bronze_query(stream, bcfg, trigger={"availableNow": True})
        q.awaitTermination(180)
        assert q.exception() is None
        _run_stream(spark, cfg)
    accepted = [{**r, "_table": t} for t in ("table_path", "late_path")
                for r in _load(spark, getattr(cfg, t))]
    return Lake(cfg, accepted, _load(spark, cfg.dlq_path),
                {r["dlq_key"] for r in _load(spark, cfg.resolutions_path)},
                _load(spark, cfg.bronze_path))


@pytest.fixture(scope="module")
def lake(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Lake:
    return run(spark, tmp_path_factory.mktemp("odd") / "lake", messages())


def verdict(r: dict[str, Any]) -> og.Verdict:
    return og.classify(r["raw_value"], topic=TOPIC, partition=0, offset=r["kafka_offset"],
                       ingest_time=r["ingest_time"].replace(tzinfo=UTC), rules_version=3,
                       decode_error=r["decode_error"])


def test_every_message_ends_in_exactly_one_place(lake: Lake) -> None:
    assert sorted(r["kafka_offset"] for r in lake.bronze) == list(range(N))
    passes, fails = {}, {}
    for r in lake.bronze:
        v = verdict(r)
        if v.rejected:
            fails.setdefault(v.dlq_key, []).append((r["kafka_offset"], v))
        else:
            passes.setdefault(v.event_id, []).append((r["kafka_offset"], v))
    # Silver and late: every event with a valid message, once, from one of its own messages.
    got = {r["event_id"]: r for r in lake.accepted}
    assert len(got) == len(lake.accepted), "an event is there twice"
    assert got.keys() == passes.keys()
    for event_id, r in got.items():
        found = [v for offset, v in passes[event_id] if offset == r["kafka_offset"]]
        assert found and tuple(r["quality_flags"]) == found[0].flags, event_id
    # The dead letters: every message without a valid copy, once, under its own key.
    dead = {r["dlq_key"]: r for r in lake.dead}
    assert len(dead) == len(lake.dead), "a dead letter is there twice"
    waiting = {k for k, found in fails.items() if found[0][1].event_id not in got
               or not found[0][1].keyed}
    assert dead.keys() - lake.resolved == waiting
    for key, r in dead.items():
        assert any((offset, v.reason_code, v.reasons) == (
            r["kafka_offset"], r["reason_code"], tuple(r["reasons"])) for offset, v in fails[key]
        ), key
    # The mix has what it should have.
    n = Counter(r["reason_code"] for r in lake.dead)
    assert all(n[k] >= 10 for k in ("not_json", "bad_avro", "bad_patch_format", "not_storable",
                                    "bad_enum")), n
    where = Counter(r["_table"] for r in lake.accepted)
    assert where["table_path"] > 400 and where["late_path"] >= 5, where


def test_verify_and_gold_agree(spark: SparkSession, lake: Lake, tmp_path: Path) -> None:
    """Verify's whole check with a manifest of 50 good events, then gold and verify's gold check."""
    s = lake.silver
    copies = Counter(r["event_id"] for r in lake.bronze)
    avro_offsets = {r["kafka_offset"] for r in lake.bronze if r["raw_bytes"] is not None}
    ids = sorted(r["event_id"] for r in lake.accepted if r["kafka_offset"] not in avro_offsets
                 and copies[r["event_id"]] == 1 and not r["quality_flags"])[-50:]
    manifest = tmp_path / "run.json"
    manifest.write_text(json.dumps({
        "manifest_version": 1, "run_id": "r1", "seed": 1, "topic": TOPIC,
        "totals": {"matches": 1, "events_generated": 50, "events_delivered": 50,
                   "events_failed": 0},
        "matches": {"m-1": {"events_generated": 50, "events_delivered": 50, "max_match_seq": 50,
                            "partitions": [0], "event_ids": ids}}, "failed_event_ids": []}))
    rep = vm.verify_silver(spark, manifest, s.table_path, s.late_path, s.control_path,
                           s.checkpoint_path, s.bronze_path, 7,
                           bronze_checkpoint=str(Path(s.bronze_path).parent / "cp_bronze"))
    failed, notes = vm.evaluate_silver(rep)
    assert not failed, "\n".join(notes)
    assert rep["dlq"]["r11"]["checkable"] and rep["missing_ids"] == 0
    gold = GoldJobConfig(s)
    assert gd.run_gold(spark, gold, None)["status"] == "completed"
    result, why = vm.evaluate_gold(vm.gold_section(
        spark, s.table_path, s.late_path, s.control_path, s.replays_path, gold.gold_path))
    assert result == "PASS", why


def test_two_events_in_one_message_leave_a_trace_that_stays(spark: SparkSession, tmp_path: Path
                                                            ) -> None:
    """The dead letter has the offset as its key. With the id of A, the valid copy of A in the
    second start would mark the only trace of B as solved."""
    a, b, c = (raw(ev(x, when=T0)) for x in "ABC")
    got = run(spark, tmp_path / "lake", [a + b, a + b"]" + b, c, a, a + b"\n" + b, c])
    assert sorted(r["event_id"] for r in got.accepted) == ["A", "C"]
    assert {r["dlq_key"]: (r["reason_code"], r["event_id"]) for r in got.dead} == {
        f"off:{TOPIC}/0/{offset}": ("not_json", None) for offset in (0, 1, 4)}
    assert got.resolved == set()
    assert not any(r["key_kind"] == KEY_KIND_ID for r in got.dead)
