"""Verify's own quality gates, for oracle rules R11 and R14 (Phase 3 slice 2, D3.7 Q1 A).

Standard library only. It imports nothing from the job (`streaming/gates.py`,
`streaming/silver.py`, `streaming/schemas.py`, `streaming/bronze.py`): it reads each
bronze row's `raw_value` with a small JSON reader of its own instead of Spark's, and states the
rules again. (An Avro message's text comes from streaming/oracle_avro.py.) A bug in the
job's parser or rules then shows up as an R11 FAIL instead of being shared by the job and
its check. tests/unit/test_oracle_gates.py asserts the
import list.

What it copies from the job, on purpose (each pinned by the shared corpus,
tests/gates_corpus.py, which both this module's unit test and the job's Spark test run):

* JSON as Spark reads it (Jackson; D5.7), which is not quite the standard. Python's `json` refuses
  or takes other things, and ends in an error on deep nesting and on very long numbers.
    - Texts may stand in 'single quotes'. At most 1,000 levels, digits per number and 50,000
      characters per name.
    - Spark reads a message twice. `json_object_keys` (H1) takes control characters inside texts
      as they are, but no NaN or Infinity; `from_json` (the fields) the other way round.
    - Rules versions 1 and 2 look at the first object only and do not see what stands behind it.
      From version 3 on, a message that is not exactly one JSON object is H1 and gives no field.
* the fields (`from_json`, PERMISSIVE, D3.2 P1):
    - no JSON object -> every field NULL (and H1);
    - a field of the wrong JSON type becomes NULL, only that field: an int field takes a
      JSON integer token in range (int32; int64 for `gold`), never a string ("7"), a
      float, or a boolean; a string field takes a JSON string, and any other non-null
      value becomes its JSON text (Spark copies the token's structure; an integer
      becomes its digits, pinned by corpus row 56);
    - absent and null are the same (NULL). Of a name that stands twice the last value counts that
      has the right type;
    - `event_time` is a string parsed with `yyyy-MM-dd'T'HH:mm:ss.SSSX`, in capitals or not, with
      one to three digits after the point; anything else is NULL (H3), and so is every time
      outside the years 1 to 9999 (D5.5).
* the key check (job's key_ok, C3): parse_ok (the six parse fields non-NULL) and a
  non-blank event_id and a non-NULL event_time. "Blank" means empty after removing
  SPACES only: Spark's `trim` strips ' ' (U+0020), not tabs or newlines.
* rules A1, A2, H1-H11 / S1-S5 of rules versions 1 to 4, reason_code = the first failing hard
  rule in the fixed order, `reasons` = every failing hard rule, `flags` = every soft rule. Version 4
  takes a purchase without a price and flags it (S5).

Known differences: under rules versions 1 and 2, broken JSON inside the value of one of our text
fields (Spark drops this value and keeps other fields; here every field is NULL); in every version,
the last digit of some numbers with a point in a text field (Java 17 does not always write the
shortest text).
"""

from __future__ import annotations

import contextlib
import json
import math
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

RULES_VERSIONS = (1, 2, 3, 4)
# (name, type) in the job's bronze schema order. "int" = int32, "long" = int64.
FIELDS: tuple[tuple[str, str], ...] = (
    ("event_id", "string"), ("event_type", "string"), ("schema_version", "int"),
    ("event_time", "string"), ("match_id", "string"), ("match_seq", "int"),
    ("patch_version", "string"), ("region", "string"), ("player_id", "string"),
    ("champion_id", "string"), ("team", "string"), ("victim_id", "string"),
    ("item_id", "string"), ("gold", "long"), ("winning_team", "string"),
    ("duration_s", "int"), ("assists", "int"),
)
PARSE_FIELDS = ("event_id", "event_type", "schema_version", "event_time", "match_id",
                "match_seq")
NUMERIC = frozenset(n for n, t in FIELDS if t != "string")
EVENT_TYPES = ("match_start", "champion_pick", "kill", "item_purchase", "match_end")
ENVELOPE = ("event_type", "schema_version", "match_id", "match_seq", "patch_version",
            "region")
REQUIRED_BY_TYPE: dict[str, tuple[str, ...]] = {
    "match_start": (),
    "champion_pick": ("player_id", "champion_id", "team"),
    "kill": ("player_id", "champion_id", "victim_id"),
    "item_purchase": ("player_id", "champion_id", "item_id", "gold"),
    "match_end": ("winning_team", "duration_s"),
}
TYPE_FIELDS = ("player_id", "champion_id", "team", "victim_id", "item_id", "gold",
               "winning_team", "duration_s")
SCHEMA_VERSIONS = {1: (1,), 2: (1,), 3: (1, 2), 4: (1, 2)}
KEYS = ("event_id", "match_id", "player_id", "champion_id", "patch_version")
MAX_KEY, MAX_GOLD = 200, 1_000_000_000_000
TEAMS = ("blue", "red")
REGIONS: dict[int, tuple[str, ...]] = {
    1: ("EUW", "NA", "KR", "BR"),
    2: ("EUW", "NA", "KR", "BR", "SEA"),
    3: ("EUW", "NA", "KR", "BR", "SEA"),
    4: ("EUW", "NA", "KR", "BR", "SEA"),
}
EVENT_TIME_FLOOR = datetime(2020, 1, 1, tzinfo=UTC)
FUTURE_TOLERANCE = timedelta(seconds=300)
# Versions 1 and 2 end in Java's `$`, which also matches before a line ending at the very end.
_JAVA_END = "(?:\r\n|[\n\r\u0085\u2028\u2029])?"
PATCH, PLAYER = r"[0-9]+\.[0-9]+", "p_[0-9]{6}"


def _whole(pattern: str, rules_version: int) -> re.Pattern[str]:
    return re.compile(pattern + (_JAVA_END if rules_version < 3 else ""))


HARD_CODES = ("unknown_schema_id", "bad_avro", "not_json", "missing_event_id",
              "bad_event_time", "event_time_implausible",
              "unknown_event_type", "unsupported_schema_version", "missing_required_field",
              "bad_patch_format", "bad_enum", "out_of_range", "not_storable")
SOFT_CODES = ("future_event_time", "self_kill", "player_id_sentinel", "unexpected_field",
              "price_unknown")
_INT_RANGE = {"int": (-(2 ** 31), 2 ** 31 - 1), "long": (-(2 ** 63), 2 ** 63 - 1)}
# yyyy-MM-dd'T'HH:mm:ss.SSSX: a year of 4 digits, or more with a sign; 1 to 3 fraction digits;
# then Z, +HH or +HHmm. Compared with Spark in tests/spark/test_avro.py.
_TIME_RE = re.compile(r"([0-9]{4}|\+[0-9]{5,19})-([0-9]{2})-([0-9]{2})"
                      r"[Tt]([0-9]{2}):([0-9]{2}):([0-9]{2})\.([0-9]{1,3})"
                      r"([Zz]|[+-][0-9]{2}(?:[0-9]{2})?)")


class _Int(str):
    """A JSON number without point or exponent, as its digits."""


class _Copied(str):
    """The text that Spark writes for anything else that is no text."""


def _double(text: str) -> _Copied:
    """A number with a point or exponent as Java writes a double: 1e3 -> 1000.0, 1e7 -> 1.0E7."""
    x = float(text)
    if math.isinf(x) or math.isnan(x):
        return _Copied('"NaN"' if math.isnan(x) else '"Infinity"' if x > 0 else '"-Infinity"')
    sign = "-" if math.copysign(1, x) < 0 else ""
    _, digits, last = Decimal(repr(abs(x))).as_tuple()
    n = "".join(map(str, digits)).rstrip("0") or "0"
    power = len(digits) + int(last) - 1 if x else 0
    if -3 <= power < 7:
        n = "0" * -power + n if power < 0 else n.ljust(power + 1, "0")
        whole = max(power, 0) + 1
        return _Copied(f"{sign}{n[:whole]}.{n[whole:] or '0'}")
    return _Copied(f"{sign}{n[0]}.{n[1:] or '0'}E{power}")


_SPACE = re.compile(r"[ \t\r\n]*")
_NUMBER = re.compile(r"-?(?:0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?")
_NOT_A_NUMBER = re.compile(r"NaN|[+-]?Infinity|[+-]INF")
_WORD = re.compile("true|false|null")
_UNTIL = {q: re.compile(rf"([^{q}\\]*)([{q}\\])") for q in "\"'"}      # up to the quote or a \
_ESCAPES = {'"': '"', "'": "'", "\\": "\\", "/": "/", "b": "\b", "f": "\f", "n": "\n", "r": "\r",
            "t": "\t"}
_CONTROL = re.compile(r"[\0-\x1f]")
_HEX = re.compile("[0-9a-fA-F]{4}")
MAX_DEPTH, MAX_DIGITS, MAX_NAME = 1000, 1000, 50_000


class _Message:
    """One message's JSON, read from the left. Every method that finds no JSON raises ValueError.

    `fields`: as `from_json` reads (NaN and Infinity yes, bare control characters no), else as
    `json_object_keys` reads (the other way round). Without recursion: Python's own limit is lower
    than the depth that Spark takes."""

    def __init__(self, text: str, fields: bool, depth: int = MAX_DEPTH) -> None:
        self.text, self.fields, self.depth, self.i = text, fields, depth, 0

    def eat(self, what: str) -> bool:
        """The next character after spaces, if it is this one."""
        self.i = _SPACE.match(self.text, self.i).end()                    # type: ignore[union-attr]
        found = self.text.startswith(what, self.i)
        self.i += len(what) if found else 0
        return found

    def string(self) -> str:
        """The text behind an opening quote that was read."""
        until, out = _UNTIL[self.text[self.i - 1]], []
        while m := until.match(self.text, self.i):
            self.i = m.end()
            if self.fields and _CONTROL.search(m[1]):
                raise ValueError("a bare control character in a text")
            out.append(m[1])
            if m[2] != "\\":
                text = "".join(out).encode("utf-16-le", "surrogatepass").decode(
                    "utf-16-le", "surrogatepass")                      # two halves become one sign
                return re.sub("[\ud800-\udfff]", "?", text)            # one half alone: as Java
            c = self.text[self.i:self.i + 1]
            if c == "u" and _HEX.fullmatch(number := self.text[self.i + 1:self.i + 5]):
                out.append(chr(int(number, 16)))
                self.i += 4
            else:
                out.append(_ESCAPES.get(c) or self.wrong())
            self.i += 1
        return self.wrong()

    def wrong(self) -> Any:
        raise ValueError(f"no JSON at character {self.i}")

    def name(self) -> str:
        if not (self.eat('"') or self.eat("'")):
            self.wrong()
        name = self.string()
        return name if len(name) <= MAX_NAME and self.eat(":") else self.wrong()

    def plain(self) -> Any:
        """A text, a number, true, false or null."""
        if self.eat('"') or self.eat("'"):
            return self.string()
        if self.fields and (m := _NOT_A_NUMBER.match(self.text, self.i)):
            self.i = m.end()
            return _double(m[0].replace("INF", "inf"))
        if m := _WORD.match(self.text, self.i):
            self.i = m.end()
            return {"null": None}.get(m[0], _Copied(m[0]))
        m = _NUMBER.match(self.text, self.i) or self.wrong()
        self.i = m.end()
        if sum(c.isdigit() for c in m[0].lstrip("-0")) > MAX_DIGITS:      # not the 0 of 0.5
            self.wrong()
        if m[1] or m[2]:
            return _double(m[0])
        return _Int("0" if m[0] == "-0" else m[0])

    def value(self) -> Any:
        """The next value. An array or object comes back as the text that Spark copies."""
        out: list[str] = []
        ends: list[str] = []                                           # the open brackets' ends
        while True:
            if (is_object := self.eat("{")) or self.eat("["):
                ends.append("}" if is_object else "]")
                out.append("{" if is_object else "[")
                if len(ends) >= self.depth:
                    self.wrong()
                if not self.eat(ends[-1]):
                    if is_object:
                        out.append(_quoted(self.name()) + ":")
                    continue
                out.append(ends.pop())
            else:
                v = self.plain()
                if not ends:
                    return v
                out.append(_to_text(v))
            while ends:
                if self.eat(ends[-1]):
                    out.append(ends.pop())
                    continue
                if not self.eat(","):
                    self.wrong()
                out.append(",")
                if ends[-1] == "}":
                    out.append(_quoted(self.name()) + ":")
                break
            if not ends:
                return _Copied("".join(out))

    def object(self) -> list[tuple[str, Any]]:
        """The first value, which must be an object: its names and values in their order."""
        if not self.eat("{"):
            self.wrong()
        found: list[tuple[str, Any]] = []
        if self.eat("}"):
            return found
        while True:
            found.append((self.name(), self.value()))
            if self.eat("}"):
                return found
            if not self.eat(","):
                self.wrong()

    def is_object(self, alone: bool) -> bool:
        """Is the first value an object? `alone`: and nothing but spaces behind it."""
        try:
            self.object()
        except ValueError:
            return False
        self.eat("")
        return not alone or self.i == len(self.text)


def _quoted(text: str) -> str:
    """As Jackson writes it: \\u001F in capitals, every other sign as it is."""
    return re.sub(r"\\u00[0-9a-f]{2}", lambda m: "\\u" + m[0][2:].upper(),
                  json.dumps(text, ensure_ascii=False))


def _to_text(v: Any) -> str:
    """A JSON value inside an array or object, as text."""
    return "null" if v is None else str(v) if isinstance(v, _Int | _Copied) else _quoted(v)


def _convert(kind: str, v: Any) -> Any:
    """A field's value. ValueError: it has the wrong type."""
    if v is None:
        return None
    if kind == "string":
        return str(v)
    if isinstance(v, _Int) and len(v) <= 20:
        n = int(v)
        lo, hi = _INT_RANGE[kind]
        if lo <= n <= hi:
            return n
    raise ValueError(f"no {kind}")                                      # "7", 7.0, true, [], {}


def _fields(raw_value: str) -> dict[str, Any]:
    out: dict[str, Any] = dict.fromkeys(name for name, _ in FIELDS)
    try:
        found = _Message(raw_value, fields=True).object()
    except ValueError:
        return out
    kinds = dict(FIELDS)
    for name, value in found:
        if name in kinds:
            with contextlib.suppress(ValueError):                       # an earlier value stays
                out[name] = _convert(kinds[name], value)
    return out


def parse_time(text: str | None) -> datetime | None:
    """`try_to_timestamp(text, "yyyy-MM-dd'T'HH:mm:ss.SSSX")` within the years 1 to 9999, as UTC;
    None for everything else."""
    m = None if text is None else _TIME_RE.fullmatch(text)
    if m is None:
        return None
    y, mo, d, h, mi, s, ms, off = m.groups()
    ours = 2000 + int(y) % 400             # the calendar repeats every 400 years
    try:
        t = datetime(ours, int(mo), int(d), int(h), int(mi), int(s),
                     int(ms.ljust(6, "0")), tzinfo=UTC)
    except ValueError:
        return None
    if off not in "Zz":
        hours, minutes = int(off[1:3]), int(off[3:5] or 0)
        if minutes > 59 or hours * 60 + minutes > 18 * 60:
            return None
        t -= (1 if off[0] == "+" else -1) * timedelta(hours=hours, minutes=minutes)
    year = int(y) + t.year - ours                                 # the offset can change the year
    return t.replace(year=year) if 1 <= year <= 9999 else None


@dataclass(frozen=True)
class Parsed:
    """One bronze row as the job's bronze parse would give it."""

    is_object: bool                       # not H1
    fields: dict[str, Any]                # every schema field (None = NULL)
    event_time: datetime | None
    decode_error: str | None = None       # an Avro message that gave no event

    @property
    def parse_ok(self) -> bool:
        return all((self.event_time if f == "event_time" else self.fields[f]) is not None
                   for f in PARSE_FIELDS)


def parse(raw_value: str | None, decode_error: str | None = None,
          rules_version: int = RULES_VERSIONS[-1]) -> Parsed:
    """Read one Kafka value the way the job does (see the module docstring)."""
    empty = {name: None for name, _ in FIELDS}
    if raw_value is None or decode_error is not None:
        return Parsed(False, empty, None, decode_error)
    alone = rules_version >= 3
    # Spark puts the message into brackets of its own to see that nothing stands behind it.
    is_object = _Message(raw_value, fields=False, depth=MAX_DEPTH - alone).is_object(alone)
    fields = empty if alone and not is_object else _fields(raw_value)
    return Parsed(is_object, fields, parse_time(fields["event_time"]))


def _blank(v: Any) -> bool:
    """Absent, NULL or (strings) empty after stripping spaces: one meaning (F1, F7)."""
    return v is None or (isinstance(v, str) and v.strip(" ") == "")


def key_ok(p: Parsed) -> bool:
    """The job's key check (key_ok, amended by C3)."""
    return p.parse_ok and not _blank(p.fields["event_id"]) and p.event_time is not None


def check_version(rules_version: int) -> int:
    if isinstance(rules_version, bool) or rules_version not in RULES_VERSIONS:
        raise ValueError(f"unknown rules version {rules_version!r}; known: "
                         f"{list(RULES_VERSIONS)}")
    return int(rules_version)


def hard_reasons(p: Parsed, rules_version: int) -> tuple[str, ...]:
    """Every failing hard rule, in the fixed order (empty: the row passes)."""
    v = check_version(rules_version)
    f, et, typ = p.fields, p.event_time, p.fields["event_type"]

    def bad_enum(name: str, allowed: tuple[str, ...]) -> bool:
        return not _blank(f[name]) and f[name] not in allowed

    def lt(name: str, bound: int) -> bool:
        return f[name] is not None and f[name] <= bound

    def missing(event_type: str, name: str) -> bool:
        return typ == event_type and _blank(f[name]) and not (v >= 4 and name == "gold")

    def unstorable() -> bool:
        return ((f["gold"] is not None and f["gold"] > MAX_GOLD)
                or any(isinstance(x, str) and "\0" in x for n, x in f.items()
                       if n != "event_time")
                or any(f[n] is not None and len(f[n]) > MAX_KEY for n in KEYS))

    conditions = (
        ("unknown_schema_id", p.decode_error == "unknown_schema_id"),
        ("bad_avro", p.decode_error == "bad_avro"),
        ("not_json", p.decode_error is None and not p.is_object),
        ("missing_event_id", _blank(f["event_id"])),
        ("bad_event_time", et is None),
        ("event_time_implausible", et is not None and et < EVENT_TIME_FLOOR),
        ("unknown_event_type", typ is not None and typ not in EVENT_TYPES),
        ("unsupported_schema_version",
         f["schema_version"] is not None and f["schema_version"] not in SCHEMA_VERSIONS[v]),
        ("missing_required_field",
         any(_blank(f[n]) for n in ENVELOPE)
         or any(missing(t, n) for t, ns in REQUIRED_BY_TYPE.items() for n in ns)),
        ("bad_patch_format",
         not _blank(f["patch_version"]) and _whole(PATCH, v).fullmatch(f["patch_version"]) is None),
        ("bad_enum", bad_enum("team", TEAMS) or bad_enum("winning_team", TEAMS)
         or bad_enum("region", REGIONS[v])),
        ("out_of_range", lt("match_seq", 0) or lt("gold", 0) or lt("duration_s", 0)),
        ("not_storable", v >= 3 and unstorable()),
    )
    return tuple(code for code, failed in conditions if failed)


def soft_flags(p: Parsed, ingest_time: datetime | None, rules_version: int
               ) -> tuple[str, ...]:
    """Every soft rule that fires, in order. Version 3 also knows `assists` (kills only), version 4
    a purchase without a price."""
    v = check_version(rules_version)
    f, et, typ = p.fields, p.event_time, p.fields["event_type"]
    conditions = (
        ("future_event_time", et is not None and ingest_time is not None
         and et > ingest_time + FUTURE_TOLERANCE),
        ("self_kill", typ == "kill" and f["victim_id"] is not None
         and f["player_id"] is not None and f["victim_id"] == f["player_id"]),
        ("player_id_sentinel",
         not _blank(f["player_id"]) and _whole(PLAYER, v).fullmatch(f["player_id"]) is None),
        ("unexpected_field", any(typ == t and f[n] is not None
                                 for t, ns in REQUIRED_BY_TYPE.items()
                                 for n in TYPE_FIELDS if n not in ns)
         or (v >= 3 and typ in EVENT_TYPES and typ != "kill" and f["assists"] is not None)),
        ("price_unknown", v >= 4 and typ == "item_purchase" and f["gold"] is None),
    )
    return tuple(code for code, fired in conditions if fired)


@dataclass(frozen=True)
class Verdict:
    """What the gates decide for one bronze row."""

    keyed: bool
    event_id: str | None
    dlq_key: str | None          # None: the row passes every hard rule
    reason_code: str | None
    reasons: tuple[str, ...]
    flags: tuple[str, ...]

    @property
    def rejected(self) -> bool:
        return self.reason_code is not None

    @property
    def key_kind(self) -> str:
        """The DLQ's key_kind column value."""
        return "event_id" if self.keyed else "offset"


def classify(raw_value: str | None, *, topic: str, partition: int, offset: int,
             ingest_time: datetime | None, rules_version: int,
             decode_error: str | None = None) -> Verdict:
    """The gates' decision for one bronze row (its raw value + Kafka position)."""
    p = parse(raw_value, decode_error, check_version(rules_version))
    keyed = key_ok(p)
    reasons = hard_reasons(p, rules_version)
    eid = p.fields["event_id"]
    key = None
    if reasons:
        key = f"id:{eid}" if keyed else f"off:{topic}/{partition}/{offset}"
    return Verdict(keyed, eid, key, reasons[0] if reasons else None, reasons,
                   soft_flags(p, ingest_time, rules_version))
