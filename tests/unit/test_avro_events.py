"""Phase 5, slices 5.1 and 5.4: the simulator's Avro messages, their schemas, and the four damages.

The gate of 5.1 stands here: the same seed gives the same events as before, byte by byte as JSON.
"""

from __future__ import annotations

import dataclasses
import io
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import fastavro
import pytest

from common import avro_wire
from common.manifest_reader import ManifestError, parse_manifest
from simulator import corrupt
from simulator.avro_codec import Encoder
from simulator.config import SimulatorConfig, load_config
from simulator.events import EventType, GameEvent, format_event_time
from simulator.generator import generate_events
from simulator.manifest import build_manifest
from simulator.producer import PartitionOffsets
from simulator.schedule import build_schedule

START = datetime(2026, 11, 14, 12, 0, 0, tzinfo=UTC)
NUMBERS = {1: 11, 2: 12}
TOPIC_ID = "F_rleh6QQ-G9C3_3-lxn9w"


def events(version: int = 1, seed: int = 7, **kw: Any) -> list[GameEvent]:
    cfg = load_config("simulator/config.yaml", env={}, overrides={
        "seed": seed, "num_matches": 5, "event_schema": version, **kw})
    return generate_events(cfg, START)


def as_json(payload: bytes, version: int) -> bytes:
    """An Avro event as the JSON text that the simulator would have sent."""
    data = io.BytesIO(payload)
    got = fastavro.schemaless_reader(
        data, fastavro.parse_schema(json.loads(avro_wire.schema_text(version))), None)
    assert data.read() == b""
    got["event_time"] = format_event_time(got["event_time"])
    return json.dumps(got, separators=(",", ":")).encode()


# --- the wire ---------------------------------------------------------------------------------

def test_the_first_byte_tells_the_two_formats_apart() -> None:
    assert avro_wire.pack(7, b"xy") == b"\x00\x00\x00\x00\x07xy"
    assert avro_wire.split(avro_wire.pack(7, b"xy")) == (7, b"xy")
    assert avro_wire.split(b"\x00\xff\xff\xff\xff") == (2**32 - 1, b"")
    assert avro_wire.split(b"\x00\x00\x01") == (None, b"")          # no room for a number
    assert avro_wire.split(b'{"event_id": 1}') is None and avro_wire.split(b"") is None


def test_the_fingerprint_does_not_depend_on_how_the_schema_is_written() -> None:
    text = avro_wire.schema_text(1)
    other = json.dumps(dict(reversed(json.loads(text).items())))
    assert avro_wire.fingerprint(text) == avro_wire.fingerprint(other)
    assert avro_wire.fingerprint(text) != avro_wire.fingerprint(avro_wire.schema_text(2))
    with pytest.raises(ValueError):
        avro_wire.fingerprint('"string"')


def test_version_2_is_version_1_plus_one_optional_field() -> None:
    assert avro_wire.versions() == (1, 2)
    v1, v2 = (json.loads(avro_wire.schema_text(v)) for v in (1, 2))
    assert v2["fields"][:-1] == v1["fields"] and v2["name"] == v1["name"]
    new = v2["fields"][-1]
    assert (new["name"], new["type"], new["default"]) == ("assists", ["null", "int"], None)


# --- the events ---------------------------------------------------------------------------------

@pytest.mark.parametrize("version", [1, 2])
@pytest.mark.parametrize("seed", [7, 42, 99])
def test_the_same_seed_gives_the_same_events_byte_by_byte(version: int, seed: int) -> None:
    encoder = Encoder(NUMBERS)
    run = events(version, seed)
    assert len(run) > 200
    for e in run:
        number, payload = avro_wire.split(encoder.encode(e)) or (None, b"")
        assert number == NUMBERS[version]
        assert as_json(payload, version) == e.to_json_bytes()


def test_a_time_between_two_milliseconds_is_cut_off_in_both_formats() -> None:
    e = dataclasses.replace(events()[0], event_time=START + timedelta(microseconds=1999))
    assert as_json(Encoder(NUMBERS).payload(e), 1) == e.to_json_bytes()
    old = dataclasses.replace(e, event_time=datetime(1969, 12, 31, 23, 59, 59, 999_500, UTC))
    assert as_json(Encoder(NUMBERS).payload(old), 1) == old.to_json_bytes()


def test_version_2_moves_nothing_and_adds_assists_to_kills_only() -> None:
    one, two = events(1), events(2)
    assert [dataclasses.replace(e, schema_version=1, assists=None) for e in two] == one
    kills = [e.assists for e in two if e.event_type is EventType.KILL]
    assert {e.assists for e in two if e.event_type is not EventType.KILL} == {None}
    assert None in kills and {0, 1} <= set(kills) and events(2) == two
    many = [e.assists for s in range(40) for e in events(2, s) if e.event_type is EventType.KILL]
    assert set(many) == {None, *range(5)}                  # up to the other four of the team
    assert 0.17 < many.count(None) / len(many) < 0.23
    with pytest.raises(ValueError, match="no assists"):
        dataclasses.replace(one[0], assists=1)


# --- the four damages ---------------------------------------------------------------------------

def damaged(run: list[GameEvent], fraction: float = 0.4, exclude: tuple[str, ...] = ()
            ) -> dict[str, corrupt.BadEvent]:
    return corrupt.avro_run(run, 7, fraction, exclude, Encoder(NUMBERS).payload, NUMBERS)


@pytest.mark.parametrize("version", [1, 2])
def test_each_damage_is_what_it_says(version: int) -> None:
    run = {e.event_id: e for e in events(version)}
    bad = damaged(list(run.values()))
    assert {b.kind for b in bad.values()} == set(corrupt.AVRO_KINDS)
    for b in bad.values():
        good = Encoder(NUMBERS).payload(run[b.event_id])
        number, payload = avro_wire.split(b.value) or (None, b"")
        assert (b.sent_event_id, b.expected.cls, b.expected.key_kind) == (None, "dlq", "offset")
        if b.kind == "avro_cut_off":
            assert number == NUMBERS[version] and good.startswith(payload) and payload != good
        elif b.kind == "avro_wrong_number":
            assert number == NUMBERS[3 - version] and payload == good
        elif b.kind == "avro_unknown_number":
            assert number == corrupt.NO_SUCH_NUMBER and payload == good
        else:
            assert b.value[:2] == b"\x00\xff" and number not in NUMBERS.values()
        if b.expected.code == "bad_avro":             # the right reader for its number fails too
            told = next(v for v, n in NUMBERS.items() if n == number)
            with pytest.raises((EOFError, IndexError, AssertionError, ValueError)):
                as_json(payload, told)


def test_damages_have_a_hash_of_their_own_and_leave_old_runs_alone() -> None:
    run = events()
    few, more = damaged(run, 0.1), damaged(run, 0.4)
    assert few.keys() < more.keys() and all(more[k] == b for k, b in few.items())
    assert damaged(run, 0.0) == {} and not damaged(run, 1.0, tuple(few)).keys() & few.keys()
    assert not set(corrupt.AVRO_KINDS) & set(corrupt.KINDS)
    cfg = SimulatorConfig(seed=7, avro_damage_fraction=0.4, dup_fraction=1.0)
    plan = build_schedule(run, 7, cfg.lateness(), cfg.mix(run))
    copied = {p.event.event_id for p in plan if p.copy == "dup"}
    assert not copied & more.keys() and copied | more.keys() == {e.event_id for e in run}


def test_settings_that_cannot_work_are_refused() -> None:
    for kw in ({"message_format": "xml"}, {"event_schema": 3}, {"avro_damage_fraction": 2.0},
               {"avro_damage_fraction": 0.1, "message_format": "json"}):
        with pytest.raises(ValueError, match="invalid simulator config"):
            SimulatorConfig(**kw)                                           # type: ignore[arg-type]
    assert SimulatorConfig().message_format == "avro" and SimulatorConfig().event_schema == 1


# --- the manifest's word on it --------------------------------------------------------------------

def manifest(version: int = 2, number: int | None = 12, lost: int = 0, **kw: Any
             ) -> tuple[dict[str, Any], list[GameEvent]]:
    cfg = SimulatorConfig(seed=7, num_matches=5, event_schema=version, **kw)
    run = generate_events(cfg, START)
    ids = [e.event_id for e in run][lost:]
    bad = damaged(run) if cfg.avro_damage_fraction else None
    at = {e: (0, i) for i, e in enumerate(ids)}
    return build_manifest(
        run_id="v8", config=cfg.public_dict(), topic_id=TOPIC_ID, start_time=START, events=run,
        delivered_ids=ids, failed_ids=[], partitions_by_match={}, schema_number=number,
        offsets_by_partition={0: PartitionOffsets(0, len(ids) - 1, len(ids))}, bad=bad,
        bad_offsets=at, include_event_ids=cfg.manifest_include_event_ids), run


def test_the_manifest_says_how_the_run_was_written_and_who_helped() -> None:
    raw, run = manifest(lost=40)
    wire = parse_manifest(json.loads(json.dumps(raw))).wire
    assert wire is not None and (wire.format, wire.schema_version, wire.schema_number) == (
        "avro", 2, 12)
    assert wire.schema_fingerprint == avro_wire.fingerprint(avro_wire.schema_text(2))
    kills = {e.event_id: e.assists for e in run[40:] if e.event_type is EventType.KILL}
    assert wire.assists == kills and None in kills.values()

    one = parse_manifest(manifest(version=1, number=11)[0]).wire
    assert one is not None and one.assists is None and one.assists_omitted_reason is None
    plain = parse_manifest(manifest(1, None, message_format="json")[0]).wire
    assert plain is not None and (plain.format, plain.schema_number, plain.schema_fingerprint
                                  ) == ("json", None, None)
    with pytest.raises(ValueError, match="number"):
        manifest(number=None)


def test_the_manifest_lists_the_damaged_messages_like_the_other_bad_ones() -> None:
    m = parse_manifest(json.loads(json.dumps(manifest(avro_damage_fraction=0.4)[0])))
    assert m.bad_data is not None
    found = {b.kind: b.expected_code for b in m.bad_data.dlq_events()}
    assert found == corrupt.AVRO_RESULT
    one = m.bad_data.dlq_events()[0]
    assert one.dlq_key("t") == f"off:t/0/{one.kafka_offset}" and not one.id_readable


@pytest.mark.parametrize("change", [
    {"format": "xml"}, {"schema_number": None}, {"schema_fingerprint": None}, {"assists": None},
    {"assists_omitted_reason": "both"}, {"assists": {"stranger": 1}}, {"schema_version": 1}])
def test_a_manifest_that_contradicts_itself_is_refused(change: dict[str, Any]) -> None:
    raw, _ = manifest()
    with pytest.raises(ManifestError, match="wire"):
        parse_manifest({**raw, "wire": {**raw["wire"], **change}})


def test_a_version_8_manifest_must_have_the_block_and_older_ones_need_none(tmp_path: Path) -> None:
    raw, _ = manifest(1, 11)
    del raw["wire"]
    with pytest.raises(ManifestError, match="wire"):
        parse_manifest(raw)
    assert parse_manifest({**raw, "manifest_version": 7}).wire is None
