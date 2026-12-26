"""The shared gate corpus (plan section 2; DECISIONS D3.7): plain data, no Spark.

One list of (offset, message, keyed, reason_code, reasons, flags). Two independent
implementations must give exactly these rows:
  * the job's gates (Spark): tests/spark/test_dlq.py;
  * verify's own gates (stdlib, R11/R14): tests/unit/test_oracle_gates.py.
Moved here from test_dlq.py in Phase 3 slice 2 (rows 45+ added for the slice 2 kinds).
Phase 5 (D5.5): CORPUS_V3, what rules version 3 changes, and `odd_messages`, random messages on
which the two must agree (tests/spark/test_avro.py). D5.7: ODD_JSON and `odd_json`, the same for
texts that are not quite JSON. DR.3: CORPUS_V4, purchases without a price (rules version 4).
"""

from __future__ import annotations

import json
import random
from datetime import UTC, datetime, timedelta
from typing import Any

from simulator import corrupt
from simulator.events import EventType, GameEvent

T0 = datetime(2026, 11, 19, 12, 0, 0, tzinfo=UTC)


# --- event builders -------------------------------------------------------------------

def ev(event_id: str | None = "e", when: datetime = T0, kind: str = "item_purchase",
       **change: Any) -> dict[str, Any]:
    """A valid simulator event as a dict; `change` overrides fields (DROP removes one)."""
    base = dict(event_id="x" if event_id is None else event_id, event_time=when,
                match_id="m-1", match_seq=1, patch_version="14.3", region="EUW")
    per = {
        "item_purchase": dict(event_type=EventType.ITEM_PURCHASE, player_id="p_000001",
                              champion_id="ch_quillon", item_id="it_stormglass", gold=100),
        "kill": dict(event_type=EventType.KILL, player_id="p_000001", champion_id="ch_quillon",
                     victim_id="p_000002"),
        "champion_pick": dict(event_type=EventType.CHAMPION_PICK, player_id="p_000001",
                              champion_id="ch_quillon", team="blue"),
        "match_end": dict(event_type=EventType.MATCH_END, winning_team="red", duration_s=1500),
        "match_start": dict(event_type=EventType.MATCH_START),
    }[kind]
    d = GameEvent(**base, **per).to_dict()
    if event_id is None:
        d.pop("event_id")
    for k, v in change.items():
        if v is DROP:
            d.pop(k, None)
        else:
            d[k] = v
    return d


DROP = object()


def raw(d: dict[str, Any] | str) -> bytes:
    return (d if isinstance(d, str) else json.dumps(d)).encode("utf-8")


def half(d: dict[str, Any]) -> str:
    """The first half of a message's JSON text (bad kind malformed_json)."""
    text = json.dumps(d)
    return text[: len(text) // 2]


# --- the corpus --------------------------------------------------------------------------

FUTURE = datetime.now(UTC) + timedelta(days=2)
# (offset, message, keyed, reason_code, reasons, flags)
FAR = "+10000-01-01T00:00:00.000Z"
CORPUS: list[tuple[int, Any, bool, str | None, list[str], list[str]]] = [
    (1, ev("good"), True, None, [], []),
    (2, ev("g-start", kind="match_start"), True, None, [], []),
    (3, ev("g-end", kind="match_end"), True, None, [], []),
    (4, ev("g-pick", kind="champion_pick"), True, None, [], []),
    (5, ev("g-kill", kind="kill"), True, None, [], []),
    (10, "{not json", False, "not_json", ["not_json", "missing_event_id", "bad_event_time",
                                         "missing_required_field"], []),
    (11, "[1, 2]", False, "not_json", ["not_json", "missing_event_id", "bad_event_time",
                                      "missing_required_field"], []),
    (12, ev(None), False, "missing_event_id", ["missing_event_id"], []),
    (13, ev(""), False, "missing_event_id", ["missing_event_id"], []),
    (14, ev("   "), False, "missing_event_id", ["missing_event_id"], []),
    (15, ev("h3", event_time="yesterday"), False, "bad_event_time", ["bad_event_time"], []),
    (16, ev("h4", event_time="1970-01-01T00:00:01.000Z"), True, "event_time_implausible",
     ["event_time_implausible"], []),
    (17, ev("h5", event_type="teleport"), True, "unknown_event_type",
     ["unknown_event_type"], []),
    (18, ev("h6", schema_version=99), True, "unsupported_schema_version",
     ["unsupported_schema_version"], []),
    (19, ev("h7a", match_id=DROP), False, "missing_required_field",
     ["missing_required_field"], []),           # envelope field absent: parse_ok false
    (20, ev("h7b", player_id=None), True, "missing_required_field",
     ["missing_required_field"], []),
    (21, ev("h7c", champion_id=""), True, "missing_required_field",
     ["missing_required_field"], []),
    (22, ev("h7d", region=DROP), True, "missing_required_field",
     ["missing_required_field"], []),           # not a parse_ok field: still keyed
    (23, ev("h7e", schema_version="abc"), False, "missing_required_field",
     ["missing_required_field"], []),           # wrong type nulls only that field (P1)
    (24, ev("h7f", event_type=None), False, "missing_required_field",
     ["missing_required_field"], []),           # NULL type is H7, never H5
    (25, ev("h8", patch_version="14"), True, "bad_patch_format", ["bad_patch_format"], []),
    (26, ev("h9a", region="SEA"), True, "bad_enum", ["bad_enum"], []),
    (27, ev("h9b", kind="champion_pick", team="green"), True, "bad_enum", ["bad_enum"], []),
    (28, ev("h9c", kind="match_end", winning_team="none"), True, "bad_enum", ["bad_enum"], []),
    (29, ev("h10a", gold=-5), True, "out_of_range", ["out_of_range"], []),
    (30, ev("h10b", gold=0), True, "out_of_range", ["out_of_range"], []),
    (31, ev("h10c", match_seq=0), True, "out_of_range", ["out_of_range"], []),
    (32, ev("multi", event_time="1970-01-01T00:00:01.000Z", region="XX"), True,
     "event_time_implausible", ["event_time_implausible", "bad_enum"], []),
    (40, ev("s1", when=FUTURE), True, None, [], ["future_event_time"]),
    (41, ev("s2", kind="kill", victim_id="p_000001"), True, None, [], ["self_kill"]),
    (42, ev("s3", player_id="0"), True, None, [], ["player_id_sentinel"]),
    (43, ev("s4", kind="kill", gold=50), True, None, [], ["unexpected_field"]),
    (44, ev("s34", player_id="0", item_id="it_x", team="blue"), True, None, [],
     ["player_id_sentinel", "unexpected_field"]),
    # --- slice 2 kinds (simulator/corrupt.py) and two parser pins -----------------------
    (45, ev("h7g", gold="100"), True, "missing_required_field",
     ["missing_required_field"], []),           # wrong_type field: no "100" -> 100
    (46, ev("h7h", match_seq="abc"), False, "missing_required_field",
     ["missing_required_field"], []),           # wrong_type envelope: parse_ok false
    (47, half(ev("h1b")), False, "not_json", ["not_json", "missing_event_id",
                                             "bad_event_time", "missing_required_field"],
     []),                                       # malformed_json: half a message
    (48, ev("h3b", event_time="2026-11-27 10:00:00"), False, "bad_event_time",
     ["bad_event_time"], []),                   # bad_time_format
    (49, ev("h4b", event_time="1970-01-01T00:12:34.567Z"), True, "event_time_implausible",
     ["event_time_implausible"], []),           # epoch_time (F5)
    (50, ev("h7i", match_id=""), True, "missing_required_field",
     ["missing_required_field"], []),           # empty_required: '' is non-NULL, keyed
    (51, ev("h8b", patch_version="14.2.1"), True, "bad_patch_format",
     ["bad_patch_format"], []),                 # bad_patch (F8)
    (52, ev("h7j", kind="match_end", duration_s=DROP), True, "missing_required_field",
     ["missing_required_field"], []),           # a per-type number absent: keyed
    (53, ev("h10d", kind="match_end", duration_s=0), True, "out_of_range",
     ["out_of_range"], []),
    (54, ev("h7k", schema_version=DROP), False, "missing_required_field",
     ["missing_required_field"], []),           # an absent parse field: keyless
    (55, "{}", False, "missing_event_id", ["missing_event_id", "bad_event_time",
                                           "missing_required_field"], []),  # an object
    # --- times at the calendar's ends: the first five ended the job before Phase 5 ---------
    (57, ev("t1", event_time=FAR), False, "bad_event_time", ["bad_event_time"], []),
    (58, ev("t2", event_time="+999999-01-01T00:00:00.000Z"), False, "bad_event_time",
     ["bad_event_time"], []),
    (59, ev("t3", event_time="0000-12-31T23:59:59.999Z"), False, "bad_event_time",
     ["bad_event_time"], []),
    (60, ev("t4", event_time="9999-12-31T23:59:59.999Z"), True, None, [], ["future_event_time"]),
    (61, ev("t5", event_time="0001-01-03T00:00:00.000Z"), True, "event_time_implausible",
     ["event_time_implausible"], []),
    (56, ev("h5b", event_type=7), True, "unknown_event_type", ["unknown_event_type"],
     []),                                       # a number in a string field is its text
]


GOOD: tuple[str | None, list[str]] = (None, [])
UNSTORABLE: tuple[str | None, list[str]] = ("not_storable", [])
OLD_SCHEMA: tuple[str | None, list[str]] = ("unsupported_schema_version", [])
# (offset, message, (reason_code, flags) under rules versions 1 and 2, the same from 3 on)
CORPUS_V3: list[tuple[int, Any, tuple[str | None, list[str]], tuple[str | None, list[str]]]] = [
    (101, ev("n\0ul"), GOOD, UNSTORABLE),
    (102, ev("v1", item_id="it\0"), GOOD, UNSTORABLE),             # any text, not only keys
    (103, ev("k" * 200), GOOD, GOOD),
    (104, ev("k" * 201), GOOD, UNSTORABLE),
    (105, ev("\U0001f642" * 200), GOOD, GOOD),                      # characters, not bytes
    (106, ev("v2", item_id="i" * 201), GOOD, GOOD),                 # no key
    (107, ev("v3", gold=10**12), GOOD, GOOD),
    (108, ev("v4", gold=10**12 + 1), GOOD, UNSTORABLE),
    (111, ev("v7", kind="kill", schema_version=2, assists=3), OLD_SCHEMA, GOOD),
    (112, ev("v8", kind="kill", schema_version=2, assists=None), OLD_SCHEMA, GOOD),
    (113, ev("v9", schema_version=2, assists=1), OLD_SCHEMA, (None, ["unexpected_field"])),
    (114, ev("v10", assists=1), GOOD, (None, ["unexpected_field"])),
    (115, ev("v11", kind="kill", assists="1"), GOOD, GOOD),          # a text is no number: NULL
    (116, ev("v12", gold=-1, item_id="\0"), ("out_of_range", []), ("out_of_range", [])),
]

FREE: tuple[str | None, list[str]] = (None, ["price_unknown"])
NO_FIELD: tuple[str | None, list[str]] = ("missing_required_field", [])
NO_PRICE: tuple[str | None, list[str]] = ("missing_required_field", ["price_unknown"])
OUT: tuple[str | None, list[str]] = ("out_of_range", [])
# (offset, message, (reason_code, flags) under rules versions 1 to 3, the same under 4) (DR.3)
CORPUS_V4: list[tuple[int, Any, tuple[str | None, list[str]], tuple[str | None, list[str]]]] = [
    (301, ev("p1", gold=DROP), NO_FIELD, FREE),
    (302, ev("p2", gold=None), NO_FIELD, FREE),
    (303, ev("p3", gold=0), OUT, OUT),                               # wrong is not missing
    (304, ev("p4", gold=-1), OUT, OUT),
    (305, ev("p5", gold="100"), NO_FIELD, FREE),                     # a text is no number: NULL
    (306, ev("p6", gold=2**63), NO_FIELD, FREE),                     # nor is one over 64 bits
    (307, ev("p7", gold=DROP, item_id=DROP), NO_FIELD, NO_PRICE),
    (308, ev("p8", gold=DROP, player_id=DROP), NO_FIELD, NO_PRICE),
    (309, ev("p9", gold=DROP, team="blue", player_id="0"), ("missing_required_field", [
        "player_id_sentinel", "unexpected_field"]),
     (None, ["player_id_sentinel", "unexpected_field", "price_unknown"])),
    (310, ev("p10", kind="kill"), GOOD, GOOD),                       # only a purchase has a price
    (311, ev("p11", kind="match_start"), GOOD, GOOD),
    (312, ev("p12", gold=1), GOOD, GOOD),
]

# --- texts that are not quite JSON, or more than one event (D5.7) -------------------------

def with_token(field: str, token: str) -> str:
    """An event's JSON whose `field` holds `token`, as it stands."""
    return json.dumps(ev("j", **{field: "@@"})).replace('"@@"', token)


_A, _B = json.dumps(ev("A")), json.dumps(ev("B"))
NOT_JSON = "not_json"
# (offset, message, (keyed, reason_code) under rules versions 1 and 2, the same from 3 on)
ODD_JSON: list[tuple[int, str, tuple[bool, str | None], tuple[bool, str | None]]] = [
    (201, _A + _B, (True, None), (False, NOT_JSON)),                 # B vanished without a trace
    (202, _A + "\n" + _B, (True, None), (False, NOT_JSON)),
    (203, _A + "," + _B, (True, None), (False, NOT_JSON)),
    (204, _A + " and so on", (True, None), (False, NOT_JSON)),
    (205, _A + "]" + _B, (True, None), (False, NOT_JSON)),           # closes our own bracket
    (206, _A + ",0]" + _B, (True, None), (False, NOT_JSON)),
    (207, _A + "\0", (True, None), (False, NOT_JSON)),
    (208, " " + _A + " \t\r\n", (True, None), (True, None)),         # spaces are no text
    (209, "[" + _A + "]", (False, NOT_JSON), (False, NOT_JSON)),
    (210, _A.replace('"', "'"), (True, None), (True, None)),         # Spark takes single quotes
    (211, with_token("item_id", '"a\tb"'), (False, "missing_event_id"),
     (False, "missing_event_id")),                                   # a bare control character
    (212, with_token("gold", "NaN"), (True, NOT_JSON), (False, NOT_JSON)),
    (213, with_token("zz", "[-Infinity]"), (True, NOT_JSON), (False, NOT_JSON)),
    (214, with_token("zz", "[" * 998 + "]" * 998), (True, None), (True, None)),
    (215, with_token("zz", "[" * 1000 + "]" * 1000), (False, NOT_JSON), (False, NOT_JSON)),
    (216, with_token("zz", "[" * 9000), (False, NOT_JSON), (False, NOT_JSON)),
    (217, with_token("zz", "9" * 1000), (True, None), (True, None)),
    (218, with_token("zz", "9" * 5000), (False, NOT_JSON), (False, NOT_JSON)),
    (219, with_token("patch_version", '"14.3\\r"'), (True, None), (True, "bad_patch_format")),
    (220, with_token("patch_version", '"14.3\\n"'), (True, None), (True, "bad_patch_format")),
    (221, with_token("patch_version", '"14.3\\u2028"'), (True, None), (True, "bad_patch_format")),
    (222, with_token("patch_version", '"14.3\\n\\n"'), (True, "bad_patch_format"),
     (True, "bad_patch_format")),
    (223, with_token("event_time", '"2026-11-19T12:00:00.5Z"'), (True, None), (True, None)),
    (224, with_token("event_time", '"2026-11-19t12:00:00.05z"'), (True, None), (True, None)),
    (225, with_token("event_time", '"2026-11-19T12:00:00.Z"'), (False, "bad_event_time"),
     (False, "bad_event_time")),
]

LINE_ENDS = ["\u2028", "\u2029", "\x85", "\n", "\r", "\r\n", "\x0b", "\x0c", "\x1c", "\x1d",
             "\x1e"]
STRANGE = [*LINE_ENDS, "\0", "\x01", "\t", " ", "\x7f", "\xa0", "\ufeff", "\ufffd", "\uffff",
           "\u202e", "\u0301", "\U0001f642", "\\", '"', "'", "/", "%", "`", "{", "}]", "h\xe9"]
ODD_TOKENS = [
    "NaN", "Infinity", "-Infinity", "+Infinity", "-INF", "INF", "nan", "-NaN", "+1", "01", ".5",
    "5.", "-", "-0", "-0.0", "0.0", "7.0", "1e3", "1E7", "-12345.678e-9", "1e400", "1.50",
    "123456789012", "9" * 25, "9" * 1000, "9" * 1001, "0." + "9" * 1000, "0." + "9" * 1001,
    "1." + "9" * 1000, "true", "false", "null", "True", "tru", "", "x", "[]", "{}",
    '[1, 2.50, "a\\u00e9\\u001f/", {"b" : null}]', '{"a": [true, {"b": "c"}]}', "[1,,2]", "[1,]",
    "{1: 2}", "{'a': '\\''}", '"\\q"', '"\\u12"', '"\\ud83d\\ude42"', '"\\ud83d"', "'x'", "'x\"y'",
    '"x\'y"', '""', '"', "[" * 997 + "]" * 997, "[" * 998 + "]" * 998, "[" * 999 + "]" * 999,
    "[" * 1200 + "]" * 1200]
TAILS = ["", " ", "\n", "\r\n", "\t", "\x0c", "\0", "\u2028", "\x85", "\xa0", "\ufeff", "]", "}",
         ",", ",0]", "]]", "null", "0", '"', "#", "//x", "/*x*/", "{", "[", "[]", "{}"]


def odd_json(seed: int, n: int) -> list[str]:
    """Events whose JSON is odd: a strange token, a name twice, a changed character, a tail."""
    rnd = random.Random(seed)
    kinds = ["item_purchase", "kill", "champion_pick", "match_end", "match_start"]
    out = []
    for i in range(n):
        d = ev(f"json-{seed}-{i}", kind=rnd.choice(kinds))
        name = rnd.choice([*d, "zz"])
        text = json.dumps(d, ensure_ascii=rnd.random() < 0.5)
        what = rnd.randrange(6)
        if what in (0, 1):
            text = json.dumps({**d, name: "@@"}).replace('"@@"', rnd.choice(ODD_TOKENS))
        elif what == 2:
            text = text[:-1] + f', "{name}": {rnd.choice(ODD_TOKENS)}' + "}"
        elif what == 3:
            for _ in range(rnd.randint(1, 3)):
                at = rnd.randrange(len(text))
                text = text[:at] + rnd.choice(["", *STRANGE, *'"{}[],:\\ue1.-']) + text[
                    at + rnd.randint(0, 1):]
        elif what == 4:
            text += rnd.choice(TAILS) + rnd.choice(["", "", text, rnd.choice(TAILS)])
        else:
            text = rnd.choice(["", " ", "\n", "\ufeff", "[", "'", "x"]) + text.replace(
                '"', rnd.choice(["'", '"']))
        out.append(text)
    return out


def strange_events(seed: int, n: int) -> list[dict[str, Any]]:
    """Events of the right form with a strange piece in one to four of their texts, every id used
    once. 3 % are two days older than the rest."""
    rnd = random.Random(seed)
    kinds = ["item_purchase", "kill", "champion_pick", "match_end", "match_start"]
    out = []
    for i in range(n):
        when = T0 + timedelta(seconds=rnd.randrange(3600), milliseconds=rnd.randrange(1000))
        d = ev(f"e{i}", kind=rnd.choice(kinds), when=when - timedelta(days=2 * (
            rnd.random() < 0.03)), match_id=f"m{i % 60}", assists=None)
        d["schema_version"] = rnd.choice([1, 2])
        if d["event_type"] == "kill" and d["schema_version"] == 2:
            d["assists"] = rnd.choice([None, 0, 3])
        texts = [f for f in d if isinstance(d[f], str) and f != "event_time"]
        for name in rnd.sample(texts, rnd.randint(1, 4)):
            if name in ("event_type", "patch_version", "region", "team", "winning_team") \
                    and rnd.random() < 0.8:
                continue                                  # else nearly every event is refused
            piece, at = rnd.choice(STRANGE) * rnd.choice([1, 1, 2]), rnd.choice([0, 1, 99])
            d[name] = d[name][:at] + piece + d[name][at:]
        out.append(d)
    return out


ODD_TEXTS = [None, "", " ", "a\0b", "x" * 200, "x" * 201, "\U0001f642" * 201, "p_000001", "p_1",
             "blue", "red", "EUW", "SEA", "14.3", "14.3.1", "kill", "match_end", "h\u00e9", 7]
ODD_NUMBERS = [None, 0, -1, 1, 2, 3, 10**12, 10**12 + 1, 2**31, 2**63 - 1, 2**63, "7", 7.5, True]
ODD_TIMES = [None, "", "2026-11-19T12:00:00.000Z", "2026-11-19 12:00:00", FAR,
             "+10000-02-29T00:00:00.000Z", "+10001-02-29T00:00:00.000Z",
             "10000-01-01T00:00:00.000Z", "9999-12-31T23:59:59.999Z",
             "9999-12-31T23:59:59.999-01", "0001-01-01T00:00:00.000Z",
             "0001-01-01T00:00:00.000+01", "0000-01-01T00:00:00.000Z",
             "-0001-01-01T00:00:00.000Z", "2019-12-31T23:59:59.999Z",
             "2020-01-01T00:00:00.000Z", "2020-01-01T00:59:00.000+01",
             "+294246-12-31T23:59:59.999Z", "+294247-01-01T00:00:00.000Z",
             "+294248-01-01T00:00:00.000Z", "+999999-01-01T00:00:00.000Z",
             "+99999999999999999999-01-01T00:00:00.000Z", "-290307-01-01T00:00:00.000Z",
             "-290308-01-01T00:00:00.000Z", "-999999-01-01T00:00:00.000Z",
             "0000-02-29T00:00:00.000Z", "-0001-02-29T00:00:00.000Z", "-0000-01-01T00:00:00.000Z",
             "+002026-01-02T03:04:05.006Z", "+2026-01-02T03:04:05.006Z",
             "+10000-01-01T00:00:00.000+01", "2026-01-02T03:04:05.006-1800",
             "2026-01-02T03:04:05.006+1801", "2026-01-02T03:04:05.006+19",
             "2026-01-02T03:04:05.006+0160", "2026-01-02T03:04:05.006+01:00",
             "2026-01-02T03:04:05.006-00", "2026-01-02T03:04:05.5Z", "2026-01-02T03:04:05.05Z",
             "2026-01-02T03:04:05.Z", "2026-01-02t03:04:05.006z", "2026-01-02T03:04:05.006Z\n", 7]


def odd_messages(seed: int, n: int) -> list[str]:
    """Events with one to three fields replaced by odd values, as JSON texts."""
    rnd = random.Random(seed)
    kinds = ["item_purchase", "kill", "champion_pick", "match_end", "match_start"]
    out = []
    for i in range(n):
        d = ev(f"odd-{seed}-{i}", kind=rnd.choice(kinds), schema_version=rnd.choice([1, 2]))
        for name in rnd.sample([*d, "assists"], rnd.randint(1, 3)):
            pool: list[Any] = ODD_TEXTS
            if name == "event_time":
                pool = ODD_TIMES
            elif name in ("schema_version", "match_seq", "gold", "duration_s", "assists"):
                pool = ODD_NUMBERS
            d[name] = rnd.choice(pool)
        out.append(json.dumps(d))
    return out


# --- every corrupt.py kind on every type it applies to (three-way test) -------------------

def corrupt_events(t: datetime) -> list[GameEvent]:
    """One valid event of each type at time t (match m-1), for the corrupt.py cases."""
    per = {
        "match_start": {},
        "champion_pick": dict(player_id="p_000001", champion_id="ch_a", team="blue"),
        "kill": dict(player_id="p_000001", champion_id="ch_a", victim_id="p_000002"),
        "item_purchase": dict(player_id="p_000001", champion_id="ch_a", item_id="it_x",
                              gold=850),
        "match_end": dict(winning_team="red", duration_s=95),
    }
    return [GameEvent(event_id=f"e-{k}", event_type=EventType(k), event_time=t,
                      match_id="m-1", match_seq=i + 2, patch_version="14.3", region="EUW",
                      **kw) for i, (k, kw) in enumerate(per.items())]


def corrupt_cases(events: list[GameEvent]) -> list[tuple[GameEvent, corrupt.Choice]]:
    """Every kind x every type it applies to x every field / variant it can pick."""
    out = []
    for e in events:
        t = e.event_type.value
        for kind in corrupt.KINDS:
            if t not in corrupt.APPLIES_TO[kind]:
                continue
            options = corrupt.field_options(kind, t) or (None,)
            for opt in options:
                if kind == "wrong_type":
                    c = corrupt.Choice(kind, variant=opt,
                                       field="match_seq" if opt == "envelope" else "gold")
                elif kind == "new_region":
                    c = corrupt.Choice(kind, field="region")
                else:
                    c = corrupt.Choice(kind, field=opt)
                out.append((e, c))
    return out
