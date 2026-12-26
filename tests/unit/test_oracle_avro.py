"""streaming/oracle_avro.py: verify's own Avro reader and R16 (Phase 5, D5.4). That the job's reader
says the same is tested in tests/spark/test_avro.py."""

from __future__ import annotations

import ast
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from common import avro_wire
from common.manifest_reader import Wire
from simulator.avro_codec import Encoder
from simulator.config import SimulatorConfig
from simulator.corrupt import damage_avro
from simulator.events import GameEvent
from simulator.generator import generate_events
from streaming import oracle_avro as oa

LEARNED = datetime(2026, 12, 25, 8, tzinfo=UTC)
LATER = LEARNED + timedelta(minutes=5)
NUMBERS = {1: 7, 2: 9}
READER = oa.Reader({n: (avro_wire.schema_text(v), LEARNED) for v, n in NUMBERS.items()})


def sent(version: int) -> list[tuple[GameEvent, bytes]]:
    cfg = SimulatorConfig(seed=11, num_matches=2, event_schema=version)
    events = generate_events(cfg, LEARNED)
    enc = Encoder(NUMBERS)
    return [(e, enc.encode(e)) for e in events]


def wire(**kw: Any) -> Wire:
    base = dict(format="avro", schema_version=1, schema_number=7,
                schema_fingerprint=avro_wire.fingerprint(avro_wire.schema_text(1)), assists=None,
                assists_omitted_reason=None)
    return Wire(**{**base, **kw})  # type: ignore[arg-type]


def row(value: bytes | None, text: str | None, error: str | None = None,
        at: datetime = LATER, planted: bool = False) -> oa.Row:
    return oa.Row("t/0/1", value, text, error, at, planted)


@pytest.mark.parametrize("version", [1, 2])
def test_it_reads_what_the_simulator_sent(version: int) -> None:
    for e, value in sent(version):
        read = READER.read(value)
        assert (read.number, read.error) == (NUMBERS[version], None)
        assert read.event == json.loads(e.to_json_bytes())


def test_damaged_bytes() -> None:
    e, value = sent(1)[0]
    for bad in (value[:-1], value + b"\0", value[:5], avro_wire.pack(9, value[5:])):
        assert READER.read(bad).error == oa.BAD
    for unknown in (b"\0", b"\0\0\0\0", avro_wire.pack(8, value[5:])):
        assert READER.read(unknown).error == oa.UNKNOWN
    with pytest.raises(ValueError, match="no Avro message"):
        READER.read(e.to_json_bytes())


def test_the_file_beside_the_checkpoint(tmp_path: Path) -> None:
    from streaming import known_schemas as ks

    assert oa.Reader.beside(tmp_path).since == {}
    schema = avro_wire.schema_text(1)
    ks.store(tmp_path / ks.FILE_NAME, "t-value", {
        7: ks.Known(7, avro_wire.fingerprint(schema), schema, LEARNED.isoformat())})
    assert oa.Reader.beside(tmp_path).since == {7: LEARNED} and oa.FILE_NAME == ks.FILE_NAME


def test_r16_a_good_run() -> None:
    rows = [row(v, json.dumps(e.to_dict() | {"event_time": json.loads(e.to_json_bytes())
                                             ["event_time"]})) for e, v in sent(1)]
    out = oa.r16(wire(), READER, rows, {"a": None})
    assert (out["violations"], out["decoded_alike"], out["avro_rows"]) == (0, len(rows), len(rows))
    assert oa.r16_verdict(out) == ("PASS", [])


@pytest.mark.parametrize("change,says", [
    (dict(raw_value="{}"), "the job {}"),
    (dict(raw_value=None, decode_error=oa.BAD), "the bytes say an event"),
    (dict(raw_value=None, decode_error=oa.UNKNOWN), "number 7 was known since"),
    (dict(raw_bytes=None), "JSON in a avro run"),
    (dict(raw_bytes=None, decode_error=oa.BAD, planted=True), "but no bytes"),
])
def test_r16_finds_a_wrong_reading(change: dict[str, Any], says: str) -> None:
    from dataclasses import replace

    e, value = sent(1)[0]
    good = row(value, e.to_json_bytes().decode())
    assert oa.r16(wire(), READER, [good], {})["violations"] == 0
    out = oa.r16(wire(), READER, [replace(good, **change)], {})
    assert out["violations"] == 1 and says in out["examples"][0], out
    assert oa.r16_verdict(out)[0] == "FAIL"


def test_r16_a_number_that_was_learned_later_is_no_fault() -> None:
    _, value = sent(1)[0]
    out = oa.r16(wire(), READER, [row(value, None, oa.UNKNOWN, at=LEARNED - timedelta(seconds=1))],
                 {})
    assert (out["violations"], out["unknown_then"], out["unknown_still"]) == (0, 1, 0)


@pytest.mark.parametrize("kind", ["avro_unknown_number", "avro_rubbish"])
def test_r16_a_number_that_nobody_registered_is_no_number_learned_later(kind: str) -> None:
    """verify gives up R10c for a run with `unknown_then`; planted damages must not do that."""
    e, _ = sent(1)[0]
    value = damage_avro(e.event_id, kind, avro_wire.split(sent(1)[0][1])[1], 7, 9)
    out = oa.r16(wire(), READER, [row(value, None, oa.UNKNOWN, planted=True)], {})
    assert (out["violations"], out["unknown_then"], out["unknown_still"]) == (0, 0, 1)


def test_r16_the_number_means_another_schema() -> None:
    out = oa.r16(wire(schema_fingerprint="f" * 64), READER, [], {})
    assert "number 7 means" in out["examples"][0]
    _, value = sent(2)[0]
    out = oa.r16(wire(), READER, [row(value, READER.read(value).text)], {})
    assert "number 9, the run's is 7" in out["examples"][0]


def test_r16_assists() -> None:
    w = wire(schema_version=2, assists={"k1": 2, "k2": None})
    assert oa.r16(w, READER, [], {"k1": 2, "k2": None, "p": None})["violations"] == 0
    out = oa.r16(w, READER, [], {"k1": None, "k2": 0, "p": 1})
    assert out["examples"] == ["k1: assists None, sent 2", "k2: assists 0, sent None",
                               "p: assists 1, sent None"]
    left_out = wire(assists_omitted_reason="too many")
    assert oa.r16(left_out, READER, [], {"k1": 5})["violations"] == 0


def test_r16_needs_a_manifest_that_says_how_the_messages_lay() -> None:
    verdict, notes = oa.r16_verdict(oa.r16(None, READER, [], {}))
    assert verdict.startswith("not checkable") and notes[0].startswith("R16 not checkable")


def test_it_shares_no_decoder_with_the_job() -> None:
    tree = ast.parse(Path("streaming/oracle_avro.py").read_text())
    mods = {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
    mods |= {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
    assert not {m for m in mods if m and m.startswith(("streaming", "simulator", "pyspark"))}, mods
