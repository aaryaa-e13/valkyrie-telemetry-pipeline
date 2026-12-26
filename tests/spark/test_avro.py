"""Phase 5 (D5.4, D5.5) in Spark: the job reads Avro beside JSON, rules version 3, and a replay
heals messages whose schema number was unknown.

Runs inside the Spark image (make test-spark SPARK_TESTS=tests/spark/test_avro.py). Verify's own
reader (streaming/oracle_avro.py, fastavro) judges the job's (Spark's from_avro) on thousands of
damaged messages, and verify's own rules judge the job's on thousands of odd events.
"""

from __future__ import annotations

import io
import json
import random
import shutil
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

import fastavro  # noqa: E402
from pyspark.sql import DataFrame, SparkSession  # noqa: E402

from common import avro_wire  # noqa: E402
from common.manifest_reader import Wire, load_manifest  # noqa: E402
from streaming import known_schemas as ks  # noqa: E402
from streaming import oracle_avro as oa  # noqa: E402
from streaming import oracle_gates as og  # noqa: E402
from streaming import replay as rp  # noqa: E402
from streaming import verify_manifest as vm  # noqa: E402
from streaming.bronze import bronze_schema, ensure_bronze_table, to_raw_rows  # noqa: E402
from streaming.config import SilverJobConfig  # noqa: E402
from streaming.silver import REASON, REASONS, key_ok, with_gates  # noqa: E402
from streaming.spark_session import AVRO_WRITER, quiet_logs  # noqa: E402
from tests.gates_corpus import (  # noqa: E402
    CORPUS_V3,
    CORPUS_V4,
    ODD_JSON,
    ev,
    odd_json,
    odd_messages,
    raw,
)
from tests.spark.dlq_helpers import KAFKA_SCHEMA, TOPIC, _cfg, _load  # noqa: E402
from tests.spark.test_dlq_oracle import _run_stream, _sql  # noqa: E402
from tests.spark.test_replay import _replay  # noqa: E402

NOW = datetime.now(UTC).replace(microsecond=0)
T1 = NOW - timedelta(hours=1)
SCHEMAS = {1: avro_wire.schema_text(1), 9: avro_wire.schema_text(2)}      # 9: learned later
ROW = oa.Row
PLAIN = {n: fastavro.parse_schema(oa._plain(json.loads(s))) for n, s in SCHEMAS.items()}


def avro(event: dict[str, Any], number: int = 1) -> bytes:
    """An event of tests/gates_corpus.py as an Avro message; its time may be a bare number."""
    ms = event["event_time"]
    if isinstance(ms, str):
        when = datetime.strptime(ms, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=UTC)
        ms = (when - oa.EPOCH) // timedelta(milliseconds=1)
    out = io.BytesIO()
    fastavro.schemaless_writer(out, PLAIN[number], {**event, "event_time": ms})
    return avro_wire.pack(number, out.getvalue())


def kafka(spark: SparkSession, values: list[bytes], first: int = 0, when: datetime = NOW,
          known: tuple[int, ...] = (1, 9)) -> DataFrame:
    df = spark.createDataFrame([(b"m-1", v, TOPIC, 0, first + i, when)
                                for i, v in enumerate(values)], KAFKA_SCHEMA)
    return to_raw_rows(df, {n: SCHEMAS[n] for n in known})


# --- 1. the two readers ---------------------------------------------------------------------------

def damaged(n: int) -> list[bytes]:
    """Good messages of both versions with bytes changed, cut off, added or given another number."""
    rnd = random.Random(5)
    kinds = ["item_purchase", "kill", "champion_pick", "match_end", "match_start"]
    good = [avro(ev(f"e-{i}", kind=k, schema_version=v, **({"assists": i} if v == 2 else {})), n_)
            for i, k in enumerate(kinds) for v, n_ in ((1, 1), (2, 9))]
    out = list(good)
    while len(out) < n:
        b = bytearray(rnd.choice(good))
        what = rnd.randrange(4)
        if what == 0:
            for _ in range(rnd.randint(1, 3)):
                b[rnd.randrange(1, len(b))] = rnd.randrange(256)
        elif what == 1:
            b = b[:rnd.randrange(1, len(b))]
        elif what == 2:
            b += bytes(rnd.randrange(256) for _ in range(rnd.randint(1, 4)))
        else:
            b[4] = rnd.choice([1, 9, 0, 2])
        out.append(bytes(b))
    return out


def odd() -> list[bytes]:
    base = ev("odd")
    times = (0, -1, oa.FIRST_MS, oa.FIRST_MS - 1, oa.LAST_MS, oa.LAST_MS + 1, 2**63 - 1, -(2**63),
             (2**63 - 1) // 1000, (2**63 - 1) // 1000 + 1, 7)
    body = avro(base)[5:]
    return [
        *(avro({**base, "event_time": t}) for t in times),
        avro(ev("nul\0")), avro(ev("smile \U0001f642 \u00e9 \" \\ \n")),
        avro({**base, "gold": 2**63 - 1}), avro({**base, "schema_version": -(2**31)}),
        avro(base).replace(b"item_purchase", b"item_\xff\xfe_chase"),          # no UTF-8
        b"\0", b"\0\0\0", avro_wire.pack(1, b""), avro_wire.pack(2**32 - 1, body),
        avro_wire.pack(1, b"\xfe\xff\xff\xff\x0f" + body),        # a text of 2 GB, it says
        avro_wire.pack(1, b"\x01" + body), avro_wire.pack(1, b"\xff" * 40),
    ]


def test_the_job_and_verify_read_the_same(spark: SparkSession) -> None:
    values = [*odd(), *damaged(6000)]
    reader = oa.Reader({n: (s, NOW - timedelta(days=1)) for n, s in SCHEMAS.items()})
    rows = kafka(spark, values).select("kafka_offset", "raw_value", "raw_bytes", "schema_id",
                                       "decode_error", "ingest_time", "event_id", "assists",
                                       "parse_ok").collect()
    seen: dict[str | None, int] = {}
    assert len(rows) == len(values)
    for r in rows:
        value = values[r["kafka_offset"]]
        assert bytes(r["raw_bytes"]) == value
        read, wrong = reader.judge(value, NOW, r["raw_value"], r["decode_error"])
        assert wrong is None, (value, wrong)
        assert r["schema_id"] == read.number
        if read.event is not None:
            assert (r["event_id"], r["assists"]) == (read.event["event_id"],
                                                     read.event.get("assists")), value
        seen[r["decode_error"]] = seen.get(r["decode_error"], 0) + 1
    assert min(seen.get(k, 0) for k in (None, "bad_avro", "unknown_schema_id")) > 100, seen


def test_json_beside_avro_is_read_as_before(spark: SparkSession) -> None:
    values = [raw(ev("j")), raw("{not json"), b"", avro(ev("a")), raw(ev("j2", assists=2))]
    rows = kafka(spark, values).orderBy("kafka_offset").collect()
    assert [r["event_id"] for r in rows] == ["j", None, None, "a", "j2"]
    assert [r["parse_ok"] for r in rows] == [True, False, False, True, True]
    assert [r["raw_bytes"] is None for r in rows] == [True, True, True, False, True]
    assert all(r["schema_id"] is None and r["decode_error"] is None for r in rows
               if r["event_id"] != "a")
    assert [r["raw_value"] for r in rows if r["raw_bytes"] is None] == [
        v.decode() for v in values if not v.startswith(b"\0")]
    assert (rows[0]["event_time"], rows[0]["gold"]) == (rows[3]["event_time"], rows[3]["gold"])
    assert rows[4]["assists"] == 2


# --- 2. the two copies of the rules ---------------------------------------------------------------

def judged(spark: SparkSession, texts: list[bytes], version: int) -> list[Any]:
    df = with_gates(kafka(spark, texts), version).withColumn("_keyed", key_ok())
    return df.select("kafka_offset", "_keyed", REASON, REASONS, "quality_flags", "ingest_time",
                     "raw_value", "decode_error", "event_id", "item_id", "match_id").collect()


@pytest.mark.parametrize("version", og.RULES_VERSIONS)
def test_the_two_copies_of_the_rules_agree_on_odd_events(spark: SparkSession, version: int) -> None:
    texts = odd_messages(seed=version, n=3000)
    seen: dict[str | None, int] = {}
    for r in judged(spark, [t.encode() for t in texts], version):
        text = texts[r["kafka_offset"]]
        v = og.classify(text, topic=TOPIC, partition=0, offset=0, rules_version=version,
                        ingest_time=r["ingest_time"].replace(tzinfo=UTC))
        assert (r["_keyed"], r[REASON], tuple(r[REASONS]), tuple(r["quality_flags"])) == (
            v.keyed, v.reason_code, v.reasons, v.flags), text
        seen[v.reason_code] = seen.get(v.reason_code, 0) + 1
    assert ("not_storable" in seen) == (version >= 3), seen
    assert seen[None] > 100 and len(seen) >= 7, seen


@pytest.mark.parametrize("version", og.RULES_VERSIONS)
def test_what_rules_version_3_changes(spark: SparkSession, version: int) -> None:
    rows = judged(spark, [raw(m) for _, m, _, _ in CORPUS_V3], version)
    for r in rows:
        off, _, before, after = CORPUS_V3[r["kafka_offset"]]
        assert r["_keyed"] and (r[REASON], r["quality_flags"]) == (
            after if version >= 3 else before), off


@pytest.mark.parametrize("version", og.RULES_VERSIONS)
def test_a_purchase_without_a_price(spark: SparkSession, version: int) -> None:
    rows = judged(spark, [raw(m) for _, m, _, _ in CORPUS_V4], version)
    for r in rows:
        off, _, before, after = CORPUS_V4[r["kafka_offset"]]
        assert r["_keyed"] and (r[REASON], r["quality_flags"]) == (
            after if version >= 4 else before), off


@pytest.mark.parametrize("version", og.RULES_VERSIONS)
def test_what_is_one_event(spark: SparkSession, version: int) -> None:
    rows = judged(spark, [m.encode() for _, m, _, _ in ODD_JSON], version)
    for r in rows:
        off, _, before, after = ODD_JSON[r["kafka_offset"]]
        assert (r["_keyed"], r[REASON]) == (after if version >= 3 else before), off


@pytest.mark.parametrize("version", og.RULES_VERSIONS)
def test_the_two_copies_read_odd_json_the_same(spark: SparkSession, version: int) -> None:
    """Also every text that comes out. Versions 1 and 2 have a known difference in what is no JSON
    (oracle_gates' docstring): there only the reason counts."""
    texts = odd_json(seed=100 + version, n=3000)
    seen: dict[str | None, int] = {}
    for r in judged(spark, [t.encode() for t in texts], version):
        text, error = r["raw_value"], r["decode_error"]
        v = og.classify(text, topic=TOPIC, partition=0, offset=0, rules_version=version,
                        ingest_time=r["ingest_time"].replace(tzinfo=UTC), decode_error=error)
        assert r[REASON] == v.reason_code, text
        seen[v.reason_code] = seen.get(v.reason_code, 0) + 1
        if version < 3 and v.reason_code == "not_json":
            continue
        f = og.parse(text, error, version).fields
        assert (r["_keyed"], tuple(r[REASONS]), tuple(r["quality_flags"]), r["event_id"],
                r["item_id"], r["match_id"]) == (v.keyed, v.reasons, v.flags, f["event_id"],
                                                 f["item_id"], f["match_id"]), text
    assert seen[None] > 100 and seen["not_json"] > 500 and len(seen) >= 7, seen


def test_the_avro_writer_warns_no_more_and_the_rest_does(spark: SparkSession) -> None:
    quiet_logs(spark)
    log4j = spark._jvm.org.apache.logging.log4j                       # type: ignore[union-attr]
    writer, other = (log4j.LogManager.getLogger(n) for n in (
        AVRO_WRITER, "org.apache.spark.sql.avro.AvroDeserializer"))
    assert (writer.isWarnEnabled(), writer.isErrorEnabled()) == (False, True)
    assert (other.isWarnEnabled(), other.isInfoEnabled()) == (True, False)


# --- 3. a bronze table from before Phase 5 --------------------------------------------------------

def test_a_stream_goes_on_over_a_bronze_table_that_grows(spark: SparkSession, tmp_path: Path
                                                         ) -> None:
    from pyspark.sql.types import StructType

    path, cp = str(tmp_path / "bronze"), str(tmp_path / "cp")
    new = bronze_schema(spark.createDataFrame([], KAFKA_SCHEMA))
    added = ("assists", "raw_bytes", "schema_id", "decode_error")
    ensure_bronze_table(spark, path, StructType([f for f in new.fields if f.name not in added]))
    kafka(spark, [raw(ev("old"))]).drop(*added).write.format("delta").mode("append").save(path)
    seen: list[tuple[str, Any, Any]] = []

    def read() -> None:
        def batch(df: DataFrame, _: int) -> None:
            has = "assists" in df.columns
            seen.extend((r["event_id"], r["assists"] if has else "-", r["decode_error"]
                         if has else "-") for r in df.collect())
        q = (spark.readStream.format("delta").load(path).writeStream.foreachBatch(batch)
             .option("checkpointLocation", cp).trigger(availableNow=True).start())
        q.awaitTermination(120)
        assert q.exception() is None, q.exception()

    read()
    ensure_bronze_table(spark, path, new)                        # the job's start-up
    assert spark.read.format("delta").load(path).columns[-4:] == list(added)
    kafka(spark, [avro(ev("new", kind="kill", schema_version=2, assists=3), 9), b"\0"], 1).write \
        .format("delta").mode("append").save(path)
    read()
    assert sorted(seen, key=str) == [("new", 3, None), ("old", "-", "-"),
                                     (None, None, "unknown_schema_id")]
    ensure_bronze_table(spark, path, new)                        # and again: nothing to add


# --- 4. healing -----------------------------------------------------------------------------------

LATE, LATER = T1 + timedelta(minutes=1), T1 + timedelta(minutes=30)
V2 = dict(schema_version=2)
# Without h-dam: a manifest announces damaged copies, and this one does not (R10a would say so).
GOOD_IDS = ["g-1", "g-2", "g-3", "dup", "h-new", "h-old", "h-two"]


@pytest.fixture(scope="module")
def healable(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Two stream runs under rules version 3. The second meets number 9, which it does not know."""
    root = tmp_path_factory.mktemp("heal") / "lake"
    cfg = _cfg(root, rules_version=3)
    ensure_bronze_table(spark, cfg.bronze_path,
                        bronze_schema(spark.createDataFrame([], KAFKA_SCHEMA)))

    def batch(values: list[bytes], first: int, when: datetime) -> None:
        kafka(spark, values, first, when, known=(1,)).coalesce(1).write.format("delta").mode(
            "append").save(cfg.bronze_path)
        _run_stream(spark, cfg)

    batch([raw(ev("g-1", when=T1 + timedelta(minutes=10))),
           avro(ev("g-2", when=T1 + timedelta(minutes=12)))], 0, T1 + timedelta(minutes=13))
    kill = dict(kind="kill", **V2)
    batch([raw(ev("g-3", when=LATER)), avro(ev("dup", when=LATER)),
           avro(ev("dup", when=LATER, **V2), 9),                       # 4: is there already
           avro(ev("h-new", when=LATER, assists=2, **kill), 9),        # 5
           avro(ev("h-old", when=LATE, assists=None, **kill), 9),      # 6: late by its watermark
           avro(ev("h-two", when=LATER, **V2), 9),                     # 7 and 8: one event, twice
           avro(ev("h-two", when=LATER, **V2), 9),
           raw(ev("h-dam", when=LATER, region="XX")),                  # 9: a damaged copy ...
           avro(ev("h-dam", when=LATER, **V2), 9),                     # 10: ... of this one
           avro(ev("h-bad", when=LATER, region="XX", **V2), 9),        # 11: breaks a rule
           avro_wire.pack(77, avro(ev("never"))[5:]),                  # 12: never registered
           avro(ev("cut", when=LATER))[:-2],                           # 13
           raw(ev("rich", when=LATER, gold=10**12 + 1)),               # 14: no database holds it
           raw(ev("far", event_time="+999999-01-01T00:00:00.000Z")),   # 15
           raw(ev("early", event_time="0001-01-01T00:00:00.000Z"))],                   # 16
          2, LATER + timedelta(minutes=1))
    return root


@pytest.fixture
def heal(healable: Path, tmp_path: Path) -> Iterator[SilverJobConfig]:
    shutil.copytree(healable, tmp_path / "lake")
    yield _cfg(tmp_path / "lake", rules_version=3)


def learn(cfg: SilverJobConfig, since: datetime | None = None) -> str:
    """The job's file beside bronze's checkpoint after a restart: number 9 is known by now."""
    cp = Path(cfg.bronze_path).parent / "cp_bronze"
    ks.store(cp / ks.FILE_NAME, f"{TOPIC}-value", {n: ks.Known(
        n, avro_wire.fingerprint(s), s, (T1 if n == 1 else since or datetime.now(UTC)).isoformat())
        for n, s in SCHEMAS.items()})
    return str(cp)


def verdicts(spark: SparkSession, cfg: SilverJobConfig, tmp_path: Path, checkpoint: str | None,
             monkeypatch: pytest.MonkeyPatch, assists: dict[str, int | None] | None = None
             ) -> tuple[bool, list[str], dict[str, Any]]:
    """verify on this lake, with a manifest of the good events; every message counts as planted, so
    R16 looks at each one's bytes and at assists, not at the run's one format and number."""
    path = tmp_path / "run.json"
    n = len(GOOD_IDS)
    path.write_text(json.dumps({
        "manifest_version": 1, "run_id": "r1", "seed": 1, "topic": TOPIC,
        "totals": {"matches": 1, "events_generated": n, "events_delivered": n, "events_failed": 0},
        "matches": {"m-1": {"events_generated": n, "events_delivered": n, "max_match_seq": n,
                            "partitions": [0], "event_ids": GOOD_IDS}}, "failed_event_ids": []}))
    wire = Wire("avro", 2, 9, avro_wire.fingerprint(SCHEMAS[9]),
                {"h-new": 2, "h-old": None} if assists is None else assists, None)
    monkeypatch.setattr(vm, "load_manifest", lambda p: replace(load_manifest(p), wire=wire))
    monkeypatch.setattr(vm.oav, "Row", lambda *a: ROW(*a[:5], planted=True))
    rep = vm.verify_silver(spark, path, cfg.table_path, cfg.late_path, cfg.control_path,
                           cfg.checkpoint_path, cfg.bronze_path, 7, bronze_checkpoint=checkpoint)
    b_result, b_notes = vm.evaluate(vm.verify(spark, path, cfg.bronze_path, None, checkpoint),
                                    False)
    failed, notes = vm.evaluate_silver(rep)
    return failed or b_result == "FAIL", notes + b_notes, rep


REQ = rp.ReplayRequest("heal-1", 3, ("unknown_schema_id",))


def heals(spark: SparkSession, cfg: SilverJobConfig, **kw: Any) -> dict[str, Any]:
    return _replay(spark, cfg, REQ, schemas=SCHEMAS, **kw)


def state(spark: SparkSession, cfg: SilverJobConfig) -> dict[str, Any]:
    """What a replay changes, without its times."""
    ids = {t: sorted((r["event_id"], r["origin"], r["silver_batch_id"], r["assists"],
                      r["kafka_offset"]) for r in _load(spark, getattr(cfg, t)))
           for t in ("table_path", "late_path")}
    ids["resolutions"] = sorted((r["dlq_key"], r["event_id"], r["resolved_to"], r["resolved_by"])
                                for r in _load(spark, cfg.resolutions_path))
    return ids


def test_unknown_numbers_wait_as_dead_letters(spark: SparkSession, heal: SilverJobConfig,
                                              tmp_path: Path, monkeypatch: pytest.MonkeyPatch
                                              ) -> None:
    d = {r["kafka_offset"]: r for r in spark.read.format("delta").load(heal.dlq_path).select(
        "kafka_offset", "reason_code", "raw_bytes", "schema_id").collect()}
    assert {o: r["reason_code"] for o, r in d.items()} == {
        **dict.fromkeys((4, 5, 6, 7, 8, 10, 11, 12), "unknown_schema_id"), 9: "bad_enum",
        13: "bad_avro", 14: "not_storable", 15: "bad_event_time", 16: "event_time_implausible"}
    assert all(r["raw_bytes"] is not None and r["schema_id"] in (1, 9, 77)
               for o, r in d.items() if o not in (9, 14, 15, 16))
    failed, notes, rep = verdicts(spark, heal, tmp_path, None, monkeypatch)
    assert failed and any("R2:" in n for n in notes), notes
    # Known by now, but no replay yet: bronze has every event, silver and late do not.
    failed, notes, rep = verdicts(spark, heal, tmp_path, learn(heal), monkeypatch)
    assert failed and rep["missing_ids"] == 3 and rep["dlq"]["r16"]["violations"] == 0, notes
    assert not any("missing (data loss)" in n for n in notes), notes


def test_a_replay_heals_them_and_verify_agrees(spark: SparkSession, heal: SilverJobConfig,
                                               tmp_path: Path, monkeypatch: pytest.MonkeyPatch
                                               ) -> None:
    checkpoint = learn(heal)
    c = heals(spark, heal)["counts"]
    assert {k: c[k] for k in ("selected", "passed", "healed", "duplicates", "to_silver", "to_late",
                              "damaged_copies_resolved", "still_rejected",
                              "not_replayable_keyless")} == dict(
        selected=8, passed=6, healed=4, duplicates=2, to_silver=3, to_late=1,
        damaged_copies_resolved=1, still_rejected=2, not_replayable_keyless=0)
    now = state(spark, heal)
    assert [x for x in now["table_path"] if x[1]] == [
        ("h-dam", "replay", 1, None, 10), ("h-new", "replay", 1, 2, 5),
        ("h-two", "replay", 1, None, 7)]
    assert now["late_path"] == [("h-old", "replay", 1, None, 6)]
    off = f"off:{TOPIC}/0/"
    assert now["resolutions"] == sorted([
        (off + "4", "dup", "silver", "duplicate"), (off + "5", "h-new", "silver", "replay"),
        (off + "6", "h-old", "late", "replay"), (off + "7", "h-two", "silver", "replay"),
        (off + "8", "h-two", "silver", "duplicate"), (off + "10", "h-dam", "silver", "replay"),
        ("id:h-dam", "h-dam", "silver", "valid_copy")])
    failed, notes, rep = verdicts(spark, heal, tmp_path, checkpoint, monkeypatch)
    assert not failed, notes
    v = rep["dlq"]["verdicts"]
    assert (v["R9"], v["R12"], v["R16"]) == ("PASS", "PASS", "PASS"), v
    # The same again: nothing left that a new replay could bring.
    again = _replay(spark, heal, rp.ReplayRequest("heal-2", 3, ("unknown_schema_id",)),
                    schemas=SCHEMAS)["counts"]
    assert (again["selected"], again["passed"]) == (2, 0)
    # A wrong value of assists is found.
    failed, notes, _ = verdicts(spark, heal, tmp_path, checkpoint, monkeypatch, {"h-new": 1})
    assert failed and any("R16" in n and "h-new: assists 2, sent 1" in n for n in notes), notes


def test_a_replay_that_does_not_know_the_number_changes_nothing(spark: SparkSession,
                                                                heal: SilverJobConfig) -> None:
    before = state(spark, heal)
    c = _replay(spark, heal, REQ, schemas={1: SCHEMAS[1]})["counts"]
    assert (c["selected"], c["passed"]) == (8, 0) and state(spark, heal) == before


@pytest.fixture(scope="module")
def whole(spark: SparkSession, healable: Path, tmp_path_factory: pytest.TempPathFactory
          ) -> dict[str, Any]:
    """The state after a replay without a crash."""
    root = tmp_path_factory.mktemp("whole") / "lake"
    shutil.copytree(healable, root)
    cfg = _cfg(root, rules_version=3)
    heals(spark, cfg)
    return state(spark, cfg)


@pytest.mark.parametrize("step", rp.STEPS)
def test_a_crash_after_each_step_then_the_same_id_again(spark: SparkSession, heal: SilverJobConfig,
                                                        whole: dict[str, Any], step: str) -> None:
    def dies(name: str) -> None:
        if name == step:
            raise RuntimeError("killed")
    with pytest.raises(RuntimeError, match="killed"):
        heals(spark, heal, after_step=dies)
    heals(spark, heal)
    assert state(spark, heal) == whole


def test_tampering_with_a_healed_row_is_found(spark: SparkSession, heal: SilverJobConfig,
                                              tmp_path: Path, monkeypatch: pytest.MonkeyPatch
                                              ) -> None:
    """A resolution that names another event than the bytes do."""
    checkpoint = learn(heal)
    heals(spark, heal)
    _sql(spark, heal.resolutions_path,
         f"UPDATE {{t}} SET dlq_key = 'off:{TOPIC}/0/11' WHERE event_id = 'h-new'")
    failed, notes, _ = verdicts(spark, heal, tmp_path, checkpoint, monkeypatch)
    assert failed and any("R12c" in n for n in notes), notes
