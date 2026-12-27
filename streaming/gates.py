"""Quality gates (DECISIONS D3.2, plan docs/plans/phase3-plan.md section 1; D5.4, D5.5).

Every bronze row that silver reads is checked against the rules of one rules version:

* hard rules A1, A2, H1-H11 -> the row is rejected to the dead-letter table (DLQ). The
  `reason_code` is the FIRST failing rule in the fixed order below; `reasons` lists
  every failing rule. Each rule fires only on its own condition (e.g. H5 on a non-null
  unknown type; a NULL type is H7), so one fault gives exactly one expected reason.
* soft rules S1-S5 -> the row is kept and gets a flag in `quality_flags`.

Phase 5. A1 and A2 say that an Avro message could not be decoded (bronze's `decode_error`); they
hold in every rules version, because JSON never has one. Rules version 3 = version 2 plus
`not_storable` (what Postgres cannot hold, warehouse/loader/load.py) and event schema 2, and (D5.7)
a message must be exactly ONE JSON object, and no line ending may stand behind a patch or player id.
Rules version 4 (DR.3) = version 3, but a purchase whose price is not known is kept, with the flag
S5. A price of 0 or less stays H10: a wrong number is not a missing one.

Which rows are KEYED does not depend on the rule: `key_ok` (streaming/silver.py,
amended by C3) decides it. A row with an absent or wrong-typed envelope field has
parse_ok false, so it is keyless (keyed by Kafka offset in the DLQ) although its
reason is H7 (slice 0, P1). From version 3 on, a `not_json` message gives no event at all
(`events_only`), so it is keyless too.

The rule data here is plain Python (no Spark import at module level), so the config
and the unit tests can import it. The Spark expressions are built by `hard_reasons`
and `soft_flags`. Verify re-implements the rules on its own (slice 2, R11).
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

RULES_VERSIONS: tuple[int, ...] = (1, 2, 3, 4)

EVENT_TYPES: tuple[str, ...] = ("match_start", "champion_pick", "kill", "item_purchase",
                                "match_end")
# Envelope fields every type needs (event_id and event_time are H2/H3).
ENVELOPE: tuple[str, ...] = ("event_type", "schema_version", "match_id", "match_seq",
                             "patch_version", "region")
# Per-type fields, from simulator/generator.py (VERIFIED in the plan).
REQUIRED_BY_TYPE: dict[str, tuple[str, ...]] = {
    "match_start": (),
    "champion_pick": ("player_id", "champion_id", "team"),
    "kill": ("player_id", "champion_id", "victim_id"),
    "item_purchase": ("player_id", "champion_id", "item_id", "gold"),
    "match_end": ("winning_team", "duration_s"),
}
TYPE_FIELDS: tuple[str, ...] = ("player_id", "champion_id", "team", "victim_id", "item_id",
                                "gold", "winning_team", "duration_s")
NUMERIC_FIELDS: frozenset[str] = frozenset({"schema_version", "match_seq", "gold",
                                            "duration_s"})
TEXT_FIELDS: tuple[str, ...] = tuple(dict.fromkeys(
    f for f in ("event_id", *ENVELOPE, *TYPE_FIELDS) if f not in NUMERIC_FIELDS))
# The event schemas that a rules version accepts (the event's own field schema_version).
SCHEMA_VERSIONS: dict[int, tuple[int, ...]] = {1: (1,), 2: (1,), 3: (1, 2), 4: (1, 2)}
PRICE_OPTIONAL_FROM = 4            # the first rules version that takes a purchase without a price
TEAMS: tuple[str, ...] = ("blue", "red")
REGIONS: dict[int, tuple[str, ...]] = {
    1: ("EUW", "NA", "KR", "BR"),
    2: ("EUW", "NA", "KR", "BR", "SEA"),   # v2: a new region (replay demo, slice 3)
    3: ("EUW", "NA", "KR", "BR", "SEA"),
    4: ("EUW", "NA", "KR", "BR", "SEA"),
}
EVENT_TIME_FLOOR = datetime(2020, 1, 1, tzinfo=UTC)
FUTURE_TOLERANCE_S = 300          # S1, D1.13: event_time > ingest_time + 5 min
PATCH_PATTERN = r"^[0-9]+\.[0-9]+"
PLAYER_PATTERN = r"^p_[0-9]{6}"
# Java's `$` also matches before a line ending at the very end: "14.3" and "14.3\n" both passed, and
# gold showed two patches that look the same. `\z` is the end and nothing else (D5.7).
PATTERN_END: dict[int, str] = {1: "$", 2: "$", 3: r"\z", 4: r"\z"}
# not_storable: the warehouse's own limits (warehouse/loader/load.py; a unit test compares).
KEY_FIELDS: tuple[str, ...] = ("event_id", "match_id", "player_id", "champion_id",
                               "patch_version")
ONE_OBJECT = "_one_object"
MAX_KEY = 200
MAX_GOLD = 10**12

# Fixed evaluation order. Never reorder: reason_code is the first failing rule.
HARD_CODES: tuple[str, ...] = (
    "unknown_schema_id",             # A1
    "bad_avro",                      # A2
    "not_json",                      # H1
    "missing_event_id",              # H2
    "bad_event_time",                # H3
    "event_time_implausible",        # H4
    "unknown_event_type",            # H5
    "unsupported_schema_version",    # H6
    "missing_required_field",        # H7
    "bad_patch_format",              # H8
    "bad_enum",                      # H9
    "out_of_range",                  # H10
    "not_storable",                  # H11, from rules version 3 on
)
SOFT_CODES: tuple[str, ...] = (
    "future_event_time",             # S1
    "self_kill",                     # S2
    "player_id_sentinel",            # S3
    "unexpected_field",              # S4
    "price_unknown",                 # S5, from rules version 4 on
)


def check_version(rules_version: int) -> int:
    if isinstance(rules_version, bool) or rules_version not in RULES_VERSIONS:
        raise ValueError(f"unknown rules version {rules_version!r}; "
                         f"known: {list(RULES_VERSIONS)}")
    return int(rules_version)


def required_fields(rules_version: int) -> dict[str, tuple[str, ...]]:
    """The fields that each event type must have (H7) under this rules version."""
    if check_version(rules_version) < PRICE_OPTIONAL_FROM:
        return REQUIRED_BY_TYPE
    return {t: tuple(f for f in fields if f != "gold") for t, fields in REQUIRED_BY_TYPE.items()}


# --- Spark expressions --------------------------------------------------------------


def _missing(name: str) -> Column:
    """Absent, NULL or (for strings) blank after trim: one meaning (F1, F7)."""
    from pyspark.sql import functions as F

    c = F.col(name)
    if name in NUMERIC_FIELDS:
        return c.isNull()
    return c.isNull() | (F.trim(c) == F.lit(""))


def _safe(cond: Column) -> Column:
    """NULL-safe boolean: a NULL condition is false (never a NULL rule result)."""
    from pyspark.sql import functions as F

    return F.coalesce(cond, F.lit(False))


def one_object() -> Column:
    """The message is exactly one JSON object, with nothing but spaces behind it (D5.7).

    Spark reads the first value of a text and does not look at the rest: of two events in one
    message the second vanished without a trace. So the text goes into brackets as the only
    element of an array. A `]` in the message can close that array early; a second array, in which
    one more element must follow, shows it."""
    from pyspark.sql import functions as F

    return F.expr("json_object_keys(raw_value) IS NOT NULL"
                  " AND coalesce(json_array_length(concat('[', raw_value, ']')) = 1, false)"
                  " AND coalesce(json_array_length(concat('[', raw_value, ',0]')) = 2, false)")


def events_only(df: DataFrame, rules_version: int) -> DataFrame:
    """Bronze rows as this rules version sees them. From version 3 on, a message that is not
    exactly one JSON object gives no event: every field is NULL and parse_ok is false. So its dead
    letter has the Kafka offset as its key. With the id of the first object in it, a later valid
    copy of that event would mark the only trace of the second event as solved (D5.7).

    Adds the column ONE_OBJECT, which the rules of version 3 read: so the message is looked
    through once and not for every rule."""
    from pyspark.sql import functions as F

    if check_version(rules_version) < 3:
        return df
    one, fields = F.col(ONE_OBJECT), {"event_id", "event_time", "assists", *ENVELOPE,
                                      *TYPE_FIELDS}
    return df.withColumn(ONE_OBJECT, one_object()).select(*(
        (F.coalesce(F.col(c), F.lit(False)) & one).alias(c) if c == "parse_ok"
        else F.when(one, F.col(c)).alias(c) if c in fields else F.col(c) for c in df.columns), one)


def hard_conditions(rules_version: int) -> list[tuple[str, Column]]:
    """(code, condition) of this version's hard rules in the fixed order. Needs the columns of
    `events_only`."""
    from pyspark.sql import functions as F

    v = check_version(rules_version)
    et, typ = F.col("event_time"), F.col("event_type")
    per_type = F.lit(False)
    for t, fields in required_fields(v).items():
        for f in fields:
            per_type = per_type | ((typ == F.lit(t)) & _missing(f))
    envelope = F.lit(False)
    for f in ENVELOPE:
        envelope = envelope | _missing(f)
    not_blank = lambda n: ~_missing(n)  # noqa: E731
    undecoded = F.col("decode_error")
    unstorable = F.col("gold") > MAX_GOLD
    for f in TEXT_FIELDS:
        unstorable = unstorable | _safe(F.col(f).contains("\0"))
    for f in KEY_FIELDS:
        unstorable = unstorable | _safe(F.length(f) > MAX_KEY)
    rules = [(c, _safe(cond)) for c, cond in (
        ("unknown_schema_id", undecoded == F.lit("unknown_schema_id")),
        ("bad_avro", undecoded == F.lit("bad_avro")),
        ("not_json", undecoded.isNull() & (
            ~F.col(ONE_OBJECT) if v >= 3 else F.expr("json_object_keys(raw_value)").isNull())),
        ("missing_event_id", _missing("event_id")),
        ("bad_event_time", et.isNull()),
        ("event_time_implausible",
         et < F.lit(EVENT_TIME_FLOOR.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp")),
        ("unknown_event_type", typ.isNotNull() & ~typ.isin(*EVENT_TYPES)),
        ("unsupported_schema_version",
         F.col("schema_version").isNotNull() & ~F.col("schema_version").isin(
             *SCHEMA_VERSIONS[v])),
        ("missing_required_field", envelope | per_type),
        ("bad_patch_format",
         not_blank("patch_version") & ~F.col("patch_version").rlike(
             PATCH_PATTERN + PATTERN_END[v])),
        ("bad_enum",
         (not_blank("team") & ~F.col("team").isin(*TEAMS))
         | (not_blank("winning_team") & ~F.col("winning_team").isin(*TEAMS))
         | (not_blank("region") & ~F.col("region").isin(*REGIONS[v]))),
        ("out_of_range",
         (F.col("match_seq") < 1) | (F.col("gold") <= 0) | (F.col("duration_s") <= 0)),
        ("not_storable", unstorable),
    )]
    return rules if v >= 3 else rules[:-1]


def soft_conditions(rules_version: int) -> list[tuple[str, Column]]:
    """(code, condition) for S1-S5. From rules version 3 on, S4 knows `assists` (kills only).
    S5 needs version 4: before it, H7 refuses the same row."""
    from pyspark.sql import functions as F

    v = check_version(rules_version)
    typ = F.col("event_type")
    unexpected = F.lit(False)
    for t, fields in REQUIRED_BY_TYPE.items():
        for f in TYPE_FIELDS:
            if f not in fields:
                unexpected = unexpected | ((typ == F.lit(t)) & F.col(f).isNotNull())
        if v >= 3 and t != "kill":
            unexpected = unexpected | ((typ == F.lit(t)) & F.col("assists").isNotNull())
    rules = [(c, _safe(cond)) for c, cond in (
        ("future_event_time", F.col("event_time") > F.col("ingest_time")
         + F.expr(f"INTERVAL {FUTURE_TOLERANCE_S} SECONDS")),
        ("self_kill", (typ == F.lit("kill")) & (F.col("victim_id") == F.col("player_id"))),
        ("player_id_sentinel",
         ~_missing("player_id") & ~F.col("player_id").rlike(PLAYER_PATTERN + PATTERN_END[v])),
        ("unexpected_field", unexpected),
        ("price_unknown", (typ == F.lit("item_purchase")) & _missing("gold")),
    )]
    return rules if v >= PRICE_OPTIONAL_FROM else rules[:-1]


def reason_code(rules_version: int) -> Column:
    """The first failing hard rule, or NULL if the row passes every hard rule."""
    from pyspark.sql import functions as F

    return F.coalesce(*[F.when(cond, F.lit(code)) for code, cond in
                        hard_conditions(rules_version)])


def reasons(rules_version: int) -> Column:
    """Every failing hard rule, in order ([] if none)."""
    from pyspark.sql import functions as F

    return F.array_compact(F.array(*[F.when(cond, F.lit(code)) for code, cond in
                                     hard_conditions(rules_version)]))


def flags(rules_version: int) -> Column:
    """Every soft rule that fires, in order ([] if none)."""
    from pyspark.sql import functions as F

    return F.array_compact(F.array(*[F.when(cond, F.lit(code)) for code, cond in
                                     soft_conditions(rules_version)]))
