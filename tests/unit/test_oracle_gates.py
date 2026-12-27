"""streaming/oracle_gates.py: verify's own gates (stdlib) on the shared corpus, the
three-way test part 1 (corrupt.py's prediction == these gates), parser pins, independence.
"""

from __future__ import annotations

import ast
import dataclasses
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from simulator import corrupt
from simulator.events import GameEvent
from streaming import gates
from streaming import oracle_gates as og
from tests.gates_corpus import (
    CORPUS,
    CORPUS_V3,
    CORPUS_V4,
    ODD_JSON,
    corrupt_cases,
    corrupt_events,
    raw,
    with_token,
)

NOW = datetime.now(UTC)
TOPIC = "game-events"


def _verdict(message: object, offset: int = 1, version: int = 1,
             ingest: datetime = NOW) -> og.Verdict:
    text = raw(message).decode()  # type: ignore[arg-type]
    return og.classify(text, topic=TOPIC, partition=0, offset=offset, ingest_time=ingest,
                       rules_version=version)


@pytest.mark.parametrize("version", og.RULES_VERSIONS)
def test_the_corpus(version: int) -> None:
    for off, msg, keyed, reason, reasons, flags in CORPUS:
        if version >= 2 and off == 26:            # v2 accepts region SEA (replay demo)
            reason, reasons = None, []
        if version >= 4 and off == 45:            # v4 takes a purchase without a price (DR.3)
            reason, reasons, flags = None, [], ["price_unknown"]
        v = _verdict(msg, off, version)
        assert (v.keyed, v.reason_code, list(v.reasons), list(v.flags)) == (
            keyed, reason, reasons, flags), (off, v)
        if reason is None:
            assert v.dlq_key is None
        elif keyed:
            assert v.dlq_key == f"id:{v.event_id}" and v.key_kind == "event_id"
        else:
            assert v.dlq_key == f"off:{TOPIC}/0/{off}" and v.key_kind == "offset"


@pytest.mark.parametrize("version", og.RULES_VERSIONS)
def test_the_corpus_of_rules_version_3(version: int) -> None:
    for off, msg, before, after in CORPUS_V3:
        v = _verdict(msg, off, version)
        assert (v.reason_code, list(v.flags)) == (after if version >= 3 else before), (off, v)
        assert v.keyed, off


@pytest.mark.parametrize("version", og.RULES_VERSIONS)
def test_a_purchase_without_a_price(version: int) -> None:
    """Spark must give the same: tests/spark/test_avro.py."""
    for off, msg, before, after in CORPUS_V4:
        v = _verdict(msg, off, version)
        assert (v.reason_code, list(v.flags)) == (after if version >= 4 else before), (off, v)
        assert v.keyed, off


@pytest.mark.parametrize("version", og.RULES_VERSIONS)
def test_what_is_one_event(version: int) -> None:
    """Spark must give the same: tests/spark/test_avro.py. None of them may end verify."""
    for off, msg, before, after in ODD_JSON:
        v = _verdict(msg, off, version)
        assert (v.keyed, v.reason_code) == (after if version >= 3 else before), off
        if v.reason_code == "not_json" and version >= 3:
            assert v.dlq_key == f"off:{TOPIC}/0/{off}" and v.event_id is None


def test_an_avro_message_that_gave_no_event() -> None:
    for version in og.RULES_VERSIONS:
        for error in ("unknown_schema_id", "bad_avro"):
            v = og.classify(None, topic=TOPIC, partition=0, offset=5, ingest_time=NOW,
                            rules_version=version, decode_error=error)
            assert (v.reason_code, v.dlq_key) == (error, f"off:{TOPIC}/0/5")
            assert v.reasons == (error, "missing_event_id", "bad_event_time",
                                 "missing_required_field")


def test_independence_imports_nothing_but_the_standard_library() -> None:
    tree = ast.parse(Path("streaming/oracle_gates.py").read_text())
    mods = {a.name.split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.Import)
            for a in n.names}
    mods |= {n.module.split(".")[0] for n in ast.walk(tree)
             if isinstance(n, ast.ImportFrom) and n.module}
    assert mods <= set(sys.stdlib_module_names) | {"__future__"}, mods


def test_the_rule_data_matches_the_job_and_the_simulator() -> None:
    """A drift detector only: the three-way test is what proves the behaviour."""
    for name in ("EVENT_TYPES", "ENVELOPE", "REQUIRED_BY_TYPE", "TYPE_FIELDS", "TEAMS",
                 "REGIONS", "HARD_CODES", "SOFT_CODES", "SCHEMA_VERSIONS", "MAX_KEY", "MAX_GOLD",
                 "RULES_VERSIONS"):
        assert getattr(og, name) == getattr(gates, name), name
    assert og.EVENT_TIME_FLOOR == gates.EVENT_TIME_FLOOR
    assert gates.KEY_FIELDS == og.KEYS
    assert timedelta(seconds=gates.FUTURE_TOLERANCE_S) == og.FUTURE_TOLERANCE
    assert (f"^{og.PATCH}", f"^{og.PLAYER}") == (gates.PATCH_PATTERN, gates.PLAYER_PATTERN)
    for name in ("ENVELOPE", "REQUIRED_BY_TYPE", "TYPE_FIELDS"):
        assert getattr(corrupt, name) == getattr(og, name), name
    # The simulator plants its faults for versions 1 to 3, which refuse a missing price (DR.3).
    assert (*corrupt.SOFT_CODES, "price_unknown") == og.SOFT_CODES
    # Its damaged JSON cannot give the others.
    others = {*corrupt.AVRO_RESULT.values(), "not_storable"}
    assert tuple(c for c in og.HARD_CODES if c not in others) == corrupt.HARD_CODES


# --- three-way test, part 1: corrupt.py's prediction == verify's gates ------------------

MATCH_START = datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
INGEST = datetime(2026, 11, 27, 10, 0, 31, tzinfo=UTC)      # a backfill ingest time


def _events() -> list[GameEvent]:
    return corrupt_events(MATCH_START + timedelta(seconds=30, milliseconds=250))


def all_cases() -> list[tuple[GameEvent, corrupt.Choice]]:
    return corrupt_cases(_events())


def test_three_way_part1_every_kind_and_variant() -> None:
    cases = all_cases()
    assert {c.kind for _, c in cases} == set(corrupt.KINDS)
    assert {c.variant for _, c in cases if c.kind == "wrong_type"} == {"envelope", "field"}
    for e, c in cases:
        value, sent = corrupt.corrupt_value(e, c, MATCH_START)
        x = corrupt.expected_for(c, e.event_type.value)
        v = og.classify(value.decode(), topic=TOPIC, partition=3, offset=77,
                        ingest_time=INGEST, rules_version=corrupt.RULES_VERSION_EXPECTED)
        label = (e.event_type.value, c)
        if x.cls == "dlq":
            assert v.reason_code == x.code, (label, v)
            assert v.keyed == (x.key_kind == "id"), (label, v)
            assert v.dlq_key == (f"id:{e.event_id}" if x.key_kind == "id"
                                 else f"off:{TOPIC}/3/77"), label
        else:
            assert (v.reason_code, v.flags) == (None, (x.code,)), (label, v)
            assert v.keyed and v.event_id == e.event_id
        if sent is not None and sent != "":
            assert v.event_id == sent, label


def test_good_events_pass_with_no_flag() -> None:
    for e in _events():
        v = og.classify(e.to_json_bytes().decode(), topic=TOPIC, partition=0, offset=1,
                        ingest_time=INGEST, rules_version=1)
        assert (v.keyed, v.reason_code, v.flags) == (True, None, ()), (e.event_type, v)


def test_new_region_is_accepted_under_rules_v2() -> None:
    e = _events()[2]
    value, _ = corrupt.corrupt_value(e, corrupt.Choice("new_region", field="region"),
                                     MATCH_START)
    v = og.classify(value.decode(), topic=TOPIC, partition=0, offset=1, ingest_time=INGEST,
                    rules_version=2)
    assert v.reason_code is None


# --- parser pins (the Spark behaviour this module copies, D3.2 P1) -----------------------

@pytest.mark.parametrize("text,field,want", [
    ('{"match_seq": "7"}', "match_seq", None),                 # no string -> int coercion
    ('{"match_seq": 7.0}', "match_seq", None),
    ('{"match_seq": true}', "match_seq", None),
    ('{"match_seq": 2147483648}', "match_seq", None),          # int32 overflow
    ('{"match_seq": -2147483648}', "match_seq", -2147483648),
    ('{"gold": 2147483648}', "gold", 2147483648),             # gold is int64
    ('{"region": 7}', "region", "7"),       # an int -> its digits (Spark: corpus row 56)
    ('{"region": null}', "region", None),
    # D5.7: what Spark's reader does otherwise than Python's (each compared with Spark)
    ("{'region': 'a\\'b'}", "region", "a'b"), ('{"region": NaN}', "region", '"NaN"'),
    ('{"region": 1.50}', "region", "1.5"), ('{"region": 1e3}', "region", "1000.0"),
    ('{"region": 12345678.0}', "region", "1.2345678E7"), ('{"region": 0.0001}', "region", "1.0E-4"),
    ('{"region": -0}', "region", "0"), ('{"region": 1e999}', "region", '"Infinity"'),
    ('{"region": [1.0, {"a": "\\u001f"}]}', "region", '[1.0,{"a":"\\u001F"}]'),
    ('{"region": "\\ud83d\\ude42\\ud83d"}', "region", "\U0001f642?"),
    ('{"gold": 5, "gold": "x"}', "gold", 5), ('{"gold": 5, "gold": null}', "gold", None),
    ('{"gold": 1' + "0" * 999 + "}", "gold", None),
])
def test_field_conversion(text: str, field: str, want: object) -> None:
    assert og.parse(text, None, 1).fields[field] == want


@pytest.mark.parametrize("text,want", [
    ("2026-11-27T10:00:00.123Z", datetime(2026, 11, 27, 10, 0, 0, 123000, tzinfo=UTC)),
    ("2026-11-27T10:00:00Z", None),                            # no milliseconds
    ("2026-11-27 10:00:00.123Z", None),
    ("2026-11-27T10:00:00.5Z", datetime(2026, 11, 27, 10, 0, 0, 500000, tzinfo=UTC)),
    ("2026-11-27t10:00:00.05z", datetime(2026, 11, 27, 10, 0, 0, 50000, tzinfo=UTC)),
    ("2026-11-27T10:00:00.Z", None),
    ("2026-02-30T10:00:00.000Z", None),                        # not a date
    ("2026-11-27T10:00:00.1234Z", None),
    ("9999-12-31T23:59:59.999Z", datetime(9999, 12, 31, 23, 59, 59, 999000, tzinfo=UTC)),
    ("9999-12-31T23:59:59.999-01", None),                      # the year 10000 in UTC
    ("+10000-02-29T00:00:00.000Z", None),
    ("10000-01-01T00:00:00.000Z", None),                       # Spark wants the plus sign
    ("+10000-01-01T00:00:00.000+01", datetime(9999, 12, 31, 23, tzinfo=UTC)),
    ("+002026-01-02T03:04:05.006Z", datetime(2026, 1, 2, 3, 4, 5, 6000, tzinfo=UTC)),
    ("+2026-01-02T03:04:05.006Z", None),                       # a sign wants 5 digits
    ("+999999-01-01T00:00:00.000Z", None),
    ("0001-01-01T00:00:00.000Z", datetime.min.replace(tzinfo=UTC)),
    ("0001-01-01T00:00:00.000+01", None),
    ("0000-12-31T23:30:00.000-01", datetime(1, 1, 1, 0, 30, tzinfo=UTC)),
    ("0000-02-29T00:00:00.000Z", None), ("-0001-01-01T00:00:00.000Z", None),
    ("2026-01-02T03:04:05.006-1800", datetime(2026, 1, 2, 21, 4, 5, 6000, tzinfo=UTC)),
    ("2026-01-02T03:04:05.006+1801", None), ("2026-01-02T03:04:05.006+0160", None),
    (None, None),
])
def test_event_time_format(text: str | None, want: datetime | None) -> None:
    assert og.parse_time(text) == want


def test_deep_and_long_messages_do_not_end_verify() -> None:
    """json.loads raised RecursionError and ValueError here, outside of what was caught."""
    for token, reason in (("[" * 100_000, "not_json"), ('{"a":' * 5000 + "1", "not_json"),
                          ("[" * 990 + "]" * 990, None), ("9" * 100_000, "not_json")):
        for version in og.RULES_VERSIONS:
            assert _verdict(with_token("zz", token), version=version).reason_code == reason


@pytest.mark.parametrize("text", ["", "{bad", "[1, 2]", "7", '"x"', "null"])
def test_not_an_object_is_h1_with_every_field_null(text: str) -> None:
    p = og.parse(text)
    assert not p.is_object and all(v is None for v in p.fields.values())
    assert og.hard_reasons(p, 1)[0] == "not_json"


def test_blank_means_spaces_only_as_spark_trim() -> None:
    base = dataclasses.asdict(_events()[0]) | {"event_type": "match_start",
                                               "event_time": "2026-11-27T10:00:00.000Z"}
    import json
    assert not og.key_ok(og.parse(json.dumps(base | {"event_id": "   "})))
    assert og.key_ok(og.parse(json.dumps(base | {"event_id": "\t"})))   # trim keeps a tab


def test_unknown_rules_version_is_refused() -> None:
    with pytest.raises(ValueError, match="unknown rules version"):
        og.hard_reasons(og.parse("{}"), 5)
