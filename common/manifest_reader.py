"""Read simulator run manifests of any supported version (standard library only).

Used by verification (Spark container) and the e2e orchestrator (laptop), so it
must not import pyspark or confluent_kafka.

Supported versions:
    1  event ids per match, counts, checksum. No Kafka offsets.
    2  as v1, plus `kafka_offsets` {partition: {min, max, count}}.
    3  as v2, plus `pacing`, `late_counts` and `late_events` (deliberate lateness).
    4  as v3, plus `bad_data` (deliberate bad data, Phase 3 slice 2): None when bad-data
       mode was off. Otherwise its counts and, unless left out, one BadEventEntry per
       delivered corrupted event with its expected result and Kafka (partition, offset).
    5  as v4, plus copies and a shuffled send order (Phase 4 slice 5a, D4.4):
       `messages_delivered` (copies included; v1-v4: None, one message per id),
       `duplicates`, `shuffle` and `bad_copies` (each None when off). event_ids and
       events_delivered keep their meaning: the unique logical ids.
    6  as v5, plus `topic_id` (Phase 4 slice 8b, D4.9): the Kafka ID of the topic the run was
       sent to. A v6 file without a usable one is refused. v1-v5: None (not recorded).

    7  as v6, plus `cheating` (Phase 6b, D6b.1): who cheated on purpose; None when cheating was
       off. A v7 file without the key is refused, and so is one whose settings say that players
       cheat while the block is null. v1-v6: None (the simulator could not do it).
    8  as v7, plus `wire` (Phase 5, D5.3, D5.6): JSON or Avro, the schema's version, number and
       fingerprint, and for version 2 each delivered kill's `assists`. A v8 file without it is
       refused. v1-v7: None, which means JSON in schema version 1; there was nothing else.

What "no lateness information" means depends on the version:
    v1/v2  lateness was NOT RECORDED: `pacing`, `late_counts` and `late_events`
           are all None (never an empty collection).
    v3     `pacing` and `late_counts` are always set. `late_events` maps
           event_id -> LateEvent; an event that is not in it was sent ON TIME.
           If the writer left the list out, `late_events` is None and
           `late_events_omitted_reason` says why.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from common.topic_id import canonical_topic_id

SUPPORTED_VERSIONS = frozenset({1, 2, 3, 4, 5, 6, 7, 8})
TOPIC_ID_VERSION = 6                 # the first version that must carry the topic's Kafka ID
BAD_CLASSES = frozenset({"dlq", "flag"})
KEY_KINDS = frozenset({"id", "offset"})
PACE_MODES = frozenset({"backfill", "realtime"})
BANDS = ("slight", "very")
EXPECTATIONS = frozenset({"keep", "may_drop"})
BAD_COPY_ORDERS = frozenset({"bad_first", "valid_first"})


class ManifestError(ValueError):
    """The manifest cannot be used (unknown version, missing ids, bad structure)."""


@dataclass(frozen=True)
class OffsetRange:
    """Offsets of a run's acknowledged messages in one partition (inclusive)."""

    min: int
    max: int
    count: int


@dataclass(frozen=True)
class Band:
    """One delay band of deliberately late events (v3)."""

    min_delay_ms: int
    max_delay_ms: int
    expected: str  # "keep" or "may_drop"


@dataclass(frozen=True)
class Pacing:
    """How the run was sent (v3)."""

    mode: str  # "backfill" or "realtime"
    time_scale: float
    assumed_watermark_s: float
    late_fraction: float
    late_too_late_share: float
    bands: dict[str, Band]  # keys "slight" and "very"
    # Measured by the simulator's send loop; None if not measured.
    future_events: int | None
    max_ahead_ms: int | None
    max_behind_ms: int | None


@dataclass(frozen=True)
class LateEvent:
    """One delivered event that was deliberately sent late (v3)."""

    event_id: str
    match_id: str
    delay_ms: int
    band: str  # "slight" or "very"
    expected: str  # "keep" or "may_drop"
    stream_lag_ms: int


@dataclass(frozen=True)
class BadEventEntry:
    """One delivered event that was corrupted on purpose (v4)."""

    event_id: str                 # logical id (in the manifest's event_ids)
    sent_event_id: str | None     # what the message carried: the id, "" or None
    match_id: str
    event_type: str
    kind: str
    variant: str | None
    field: str | None
    expected_class: str           # "dlq" or "flag"
    expected_code: str            # reason_code (dlq) or the flag (flag)
    expected_key_kind: str | None  # "id" or "offset" (dlq); None (flag)
    kafka_partition: int
    kafka_offset: int

    @property
    def id_readable(self) -> bool:
        """Can bronze's event_id column find this message? False for a half message
        and for a missing or blank id (bronze then finds it by offset)."""
        return (self.kind != "malformed_json" and self.sent_event_id is not None
                and self.sent_event_id.strip(" ") != "")

    def dlq_key(self, topic: str) -> str | None:
        """The DLQ row key the job must write (None for a kept, flagged row)."""
        if self.expected_class != "dlq":
            return None
        if self.expected_key_kind == "id":
            return f"id:{self.event_id}"
        return f"off:{topic}/{self.kafka_partition}/{self.kafka_offset}"


@dataclass(frozen=True)
class BadData:
    """The v4 `bad_data` section."""

    bad_fraction: float
    enabled_kinds: tuple[str, ...]
    rules_version_expected: int
    new_region_match: str | None
    bad_counts: dict[str, int]
    expected_rejections: dict[str, int]
    expected_flags: dict[str, int]
    expected_by_key_kind: dict[str, int]
    # event_id -> entry; None when the list was left out (see the reason).
    bad_events: dict[str, BadEventEntry] | None
    bad_events_omitted_reason: str | None

    @property
    def expected_dlq_count(self) -> int:
        return sum(self.expected_rejections.values())

    def dlq_events(self) -> list[BadEventEntry]:
        return [b for b in (self.bad_events or {}).values() if b.expected_class == "dlq"]

    def flag_events(self) -> list[BadEventEntry]:
        return [b for b in (self.bad_events or {}).values() if b.expected_class == "flag"]


@dataclass(frozen=True)
class Duplicates:
    """The v5 `duplicates` section: exact byte copies sent again later."""

    dup_fraction: float
    copy_window: str
    copies_planned: int
    copies_delivered: int
    ids: frozenset[str] | None          # delivered copies' ids; None when left out
    ids_omitted_reason: str | None


@dataclass(frozen=True)
class Shuffle:
    """The v5 `shuffle` section (REPORTED numbers)."""

    window_s: float
    moved: int
    max_shift_ms: int


@dataclass(frozen=True)
class BadCopyEntry:
    """One delivered bad copy (v5): the same event_id as a valid event, one keyed fault."""

    event_id: str
    match_id: str
    event_type: str
    kind: str
    field: str | None
    expected_reason: str
    order: str                    # "bad_first" or "valid_first"
    kafka_partition: int
    kafka_offset: int

    @property
    def dlq_key(self) -> str:
        """The key a DLQ row of this copy has (always keyed by id)."""
        return f"id:{self.event_id}"

    @property
    def expects_dlq_row(self) -> bool:
        """bad_first: the copy is dead-lettered; valid_first: no row (the job counts it
        as rejected_dup_of_accepted)."""
        return self.order == "bad_first"


@dataclass(frozen=True)
class BadCopies:
    """The v5 `bad_copies` section."""

    bad_copy_fraction: float
    order: str
    copies_planned: int
    copies_delivered: int
    by_reason: dict[str, int]
    copies: dict[str, BadCopyEntry] | None    # event_id -> entry; None when left out
    copies_omitted_reason: str | None


@dataclass(frozen=True)
class Cheating:
    """The v7 `cheating` section."""

    cheater_fraction: float
    cheat_strength: float
    cheaters: frozenset[str]                  # player ids
    kills_changed: int


@dataclass(frozen=True)
class Wire:
    """How a v8 run's events lay in Kafka."""

    format: str                                   # "json" or "avro"
    schema_version: int
    schema_number: int | None                     # Avro only, like the fingerprint
    schema_fingerprint: str | None
    assists: dict[str, int | None] | None         # delivered kill -> helpers; None for version 1
    assists_omitted_reason: str | None            # ... or left out, for this reason


@dataclass(frozen=True)
class Manifest:
    """The parts of a run manifest that verification needs."""

    path: Path
    version: int
    run_id: str
    seed: int | None
    topic: str | None
    events_delivered: int
    # (match_id, event_id) for every acknowledged event, in match_seq order per match.
    event_pairs: tuple[tuple[str, str], ...]
    # partition -> offsets; None for v1 manifests (offsets were not recorded).
    kafka_offsets: dict[int, OffsetRange] | None
    # The next four are None for v1/v2 manifests: lateness was not recorded.
    pacing: Pacing | None = None
    # band -> number of delivered late events (v3: always present).
    late_counts: dict[str, int] | None = None
    # event_id -> LateEvent, in send order. v3: an event not in here was on time.
    # None for v1/v2, and for v3 when the list was omitted (see the reason below).
    late_events: dict[str, LateEvent] | None = None
    late_events_omitted_reason: str | None = None
    # v4: None when bad-data mode was off (and for v1-v3: they describe good data only).
    bad_data: BadData | None = None
    # v5 (slice 5a): every acknowledged message, copies included; None for v1-v4.
    messages_delivered: int | None = None
    duplicates: Duplicates | None = None
    shuffle: Shuffle | None = None
    bad_copies: BadCopies | None = None
    # v6 (slice 8b): the topic's Kafka ID, always set; None for v1-v5 (not recorded).
    topic_id: str | None = None
    # v7 (Phase 6b): None when nobody cheated on purpose, and for v1-v6.
    cheating: Cheating | None = None
    # v8 (Phase 5): always set; None for v1-v7 (JSON, schema version 1).
    wire: Wire | None = None

    @property
    def event_ids(self) -> frozenset[str]:
        return frozenset(event_id for _, event_id in self.event_pairs)

    @property
    def expected_dlq_ids(self) -> frozenset[str]:
        """Logical ids the job must dead-letter (v4 with the list; else empty)."""
        if self.bad_data is None:
            return frozenset()
        return frozenset(b.event_id for b in self.bad_data.dlq_events())

    @property
    def bad_list_missing(self) -> bool:
        """True when bad events or bad copies were sent but their list was left out."""
        return ((self.bad_data is not None and self.bad_data.bad_events is None)
                or (self.bad_copies is not None and self.bad_copies.copies is None))

    @property
    def copy_messages(self) -> int:
        """Acknowledged extra messages (v5: messages - unique ids; v1-v4: 0)."""
        return 0 if self.messages_delivered is None else (
            self.messages_delivered - self.events_delivered)

    @property
    def bad_copy_entries(self) -> list[BadCopyEntry]:
        """The listed bad copies ([] when there are none or the list was left out)."""
        return list((self.bad_copies.copies or {}).values()) if self.bad_copies else []


def _opt_int(value: Any) -> int | None:
    return None if value is None else int(value)


def _parse_pacing(raw: Any) -> Pacing:
    mode = raw["mode"]
    if mode not in PACE_MODES:
        raise ValueError(f"unknown mode {mode!r}")
    bands: dict[str, Band] = {}
    for name in BANDS:
        b = raw["bands"][name]
        if b["expected"] not in EXPECTATIONS:
            raise ValueError(f"band {name}: unknown expected {b['expected']!r}")
        bands[name] = Band(int(b["min_delay_ms"]), int(b["max_delay_ms"]), b["expected"])
    measured = raw["measured"]
    return Pacing(
        mode=mode,
        time_scale=float(raw["time_scale"]),
        assumed_watermark_s=float(raw["assumed_watermark_s"]),
        late_fraction=float(raw["late_fraction"]),
        late_too_late_share=float(raw["late_too_late_share"]),
        bands=bands,
        future_events=_opt_int(measured["future_events"]),
        max_ahead_ms=_opt_int(measured["max_ahead_ms"]),
        max_behind_ms=_opt_int(measured["max_behind_ms"]),
    )


def _parse_late_events(
    data: dict[str, Any], counts: dict[str, int], delivered_ids: set[str]
) -> tuple[dict[str, LateEvent] | None, str | None]:
    """Return (late_events, omitted_reason) and cross-check them against the rest."""
    raw = data["late_events"]
    reason = data["late_events_omitted_reason"]
    if raw is None:
        if not reason:
            raise ValueError("late_events is null but no late_events_omitted_reason is given")
        return None, str(reason)
    if reason is not None:
        raise ValueError("late_events is present but late_events_omitted_reason is set")
    late: dict[str, LateEvent] = {}
    for entry in raw:
        item = LateEvent(
            event_id=str(entry["event_id"]),
            match_id=str(entry["match_id"]),
            delay_ms=int(entry["delay_ms"]),
            band=entry["band"],
            expected=entry["expected"],
            stream_lag_ms=int(entry["stream_lag_ms"]),
        )
        if item.band not in BANDS or item.expected not in EXPECTATIONS:
            raise ValueError(f"late event {item.event_id}: bad band or expected")
        if item.event_id in late:
            raise ValueError(f"late event {item.event_id} is listed twice")
        if item.event_id not in delivered_ids:
            raise ValueError(f"late event {item.event_id} is not a delivered event")
        late[item.event_id] = item
    listed = {name: sum(1 for e in late.values() if e.band == name) for name in BANDS}
    if listed != counts:
        raise ValueError(f"late_counts {counts} do not match the listed events {listed}")
    return late, None


def _parse_bad_data(raw: Any, delivered_ids: set[str]) -> BadData | None:
    """The v4 `bad_data` block, cross-checked (counts == list, ids delivered)."""
    if raw is None:
        return None
    entries_raw = raw["bad_events"]
    reason = raw["bad_events_omitted_reason"]
    entries: dict[str, BadEventEntry] | None = None
    if entries_raw is None:
        if not reason:
            raise ValueError("bad_events is null but no bad_events_omitted_reason is given")
    else:
        if reason is not None:
            raise ValueError("bad_events is present but bad_events_omitted_reason is set")
        entries = {}
        for e in entries_raw:
            cls = e["expected_class"]
            if cls not in BAD_CLASSES:
                raise ValueError(f"bad event {e.get('event_id')}: unknown class {cls!r}")
            key_kind = e["expected_key_kind"]
            if (cls == "dlq") != (key_kind in KEY_KINDS) or (cls == "flag" and key_kind):
                raise ValueError(f"bad event {e.get('event_id')}: key kind {key_kind!r} "
                                 f"does not fit class {cls!r}")
            item = BadEventEntry(
                event_id=str(e["event_id"]),
                sent_event_id=None if e["sent_event_id"] is None else str(e["sent_event_id"]),
                match_id=str(e["match_id"]), event_type=str(e["event_type"]),
                kind=str(e["kind"]), variant=e["variant"], field=e["field"],
                expected_class=cls,
                expected_code=str(e["expected_reason" if cls == "dlq" else "expected_flag"]),
                expected_key_kind=key_kind,
                kafka_partition=int(e["kafka_partition"]), kafka_offset=int(e["kafka_offset"]))
            if item.kafka_partition < 0 or item.kafka_offset < 0:
                raise ValueError(f"bad event {item.event_id}: negative partition or offset")
            if item.event_id in entries:
                raise ValueError(f"bad event {item.event_id} is listed twice")
            if item.event_id not in delivered_ids:
                raise ValueError(f"bad event {item.event_id} is not a delivered event")
            entries[item.event_id] = item
    bd = BadData(
        bad_fraction=float(raw["bad_fraction"]),
        enabled_kinds=tuple(str(k) for k in raw["enabled_kinds"]),
        rules_version_expected=int(raw["rules_version_expected"]),
        new_region_match=raw["new_region_match"],
        bad_counts={str(k): int(v) for k, v in raw["bad_counts"].items()},
        expected_rejections={str(k): int(v) for k, v in raw["expected_rejections"].items()},
        expected_flags={str(k): int(v) for k, v in raw["expected_flags"].items()},
        expected_by_key_kind={str(k): int(v) for k, v in raw["expected_by_key_kind"].items()},
        bad_events=entries, bad_events_omitted_reason=None if reason is None else str(reason))
    if sum(bd.expected_by_key_kind.values()) != bd.expected_dlq_count:
        raise ValueError(f"expected_by_key_kind {bd.expected_by_key_kind} does not add up to "
                         f"expected_rejections {bd.expected_dlq_count}")
    if entries is not None:
        listed: dict[str, dict[str, int]] = {"bad_counts": {}, "expected_rejections": {},
                                             "expected_flags": {}}
        for b in entries.values():
            listed["bad_counts"][b.kind] = listed["bad_counts"].get(b.kind, 0) + 1
            part = "expected_rejections" if b.expected_class == "dlq" else "expected_flags"
            listed[part][b.expected_code] = listed[part].get(b.expected_code, 0) + 1
        for name, got in listed.items():
            if got != getattr(bd, name):
                raise ValueError(f"{name} {getattr(bd, name)} do not match the listed bad "
                                 f"events {got}")
        by_key = {k: sum(1 for b in bd.dlq_events() if b.expected_key_kind == k)
                  for k in sorted(KEY_KINDS)}
        if by_key != {k: bd.expected_by_key_kind.get(k, 0) for k in sorted(KEY_KINDS)}:
            raise ValueError(f"expected_by_key_kind {bd.expected_by_key_kind} does not match "
                             f"the listed bad events {by_key}")
        seen: dict[tuple[int, int], str] = {}
        for b in entries.values():
            at = (b.kafka_partition, b.kafka_offset)
            if at in seen:
                raise ValueError(f"bad events {seen[at]} and {b.event_id} share {at}")
            seen[at] = b.event_id
    return bd


def _parse_copies(data: dict[str, Any], delivered_ids: set[str], events_delivered: int,
                  bad: BadData | None) -> dict[str, Any]:
    """The v5 fields, cross-checked (listed ids delivered, copies within the messages)."""
    messages = int(data["totals"]["messages_delivered"])
    if messages < events_delivered:
        raise ValueError(f"messages_delivered {messages} < events_delivered {events_delivered}")
    dup: Duplicates | None = None
    raw = data["duplicates"]
    if raw is not None:
        ids = raw["ids"]
        reason = raw["ids_omitted_reason"]
        if (ids is None) == (reason is None):
            raise ValueError("duplicates: give exactly one of ids and ids_omitted_reason")
        idset = None if ids is None else frozenset(str(e) for e in ids)
        if idset is not None and len(idset) != len(ids):
            raise ValueError("duplicates: an id is listed twice")
        if idset is not None and not idset <= delivered_ids:
            raise ValueError(f"duplicates: ids not delivered: {sorted(idset - delivered_ids)[:3]}")
        dup = Duplicates(float(raw["dup_fraction"]), str(raw["copy_window"]),
                         int(raw["copies_planned"]), int(raw["copies_delivered"]), idset,
                         None if reason is None else str(reason))
        if idset is not None and len(idset) > dup.copies_delivered:
            raise ValueError("duplicates: more ids listed than copies delivered")
    shuffle: Shuffle | None = None
    if data["shuffle"] is not None:
        r = data["shuffle"]
        shuffle = Shuffle(float(r["window_s"]), int(r["moved"]), int(r["max_shift_ms"]))
        if shuffle.max_shift_ms > shuffle.window_s * 1000:
            raise ValueError(f"shuffle: max_shift_ms {shuffle.max_shift_ms} > the window")
    copies: BadCopies | None = None
    raw = data["bad_copies"]
    if raw is not None:
        order = raw["order"]
        if order not in BAD_COPY_ORDERS:
            raise ValueError(f"bad_copies: unknown order {order!r}")
        listed = raw["copies"]
        reason = raw["copies_omitted_reason"]
        if (listed is None) == (reason is None):
            raise ValueError("bad_copies: give exactly one of copies and copies_omitted_reason")
        entries: dict[str, BadCopyEntry] | None = None
        if listed is not None:
            entries = {}
            bad_ids = set((bad.bad_events or {}) if bad else ())
            bad_at = {(b.kafka_partition, b.kafka_offset)
                      for b in ((bad.bad_events or {}) if bad else {}).values()}
            at: set[tuple[int, int]] = set()
            for e in listed:
                c = BadCopyEntry(
                    event_id=str(e["event_id"]), match_id=str(e["match_id"]),
                    event_type=str(e["event_type"]), kind=str(e["kind"]), field=e["field"],
                    expected_reason=str(e["expected_reason"]), order=str(e["order"]),
                    kafka_partition=int(e["kafka_partition"]),
                    kafka_offset=int(e["kafka_offset"]))
                want = c.dlq_key if c.expects_dlq_row else None
                if c.order != order or e["expected_dlq_key"] != want:
                    raise ValueError(f"bad copy {c.event_id}: order or expected_dlq_key "
                                     "does not fit the section's order")
                if c.event_id in entries:
                    raise ValueError(f"bad copy {c.event_id} is listed twice")
                if c.event_id not in delivered_ids:
                    raise ValueError(f"bad copy {c.event_id} is not a delivered event")
                if c.event_id in bad_ids:
                    raise ValueError(f"bad copy {c.event_id} is also a v4 bad event")
                where = (c.kafka_partition, c.kafka_offset)
                if min(where) < 0 or where in at or where in bad_at:
                    raise ValueError(f"bad copy {c.event_id}: offset {where} negative or "
                                     "shared with another listed message")
                at.add(where)
                entries[c.event_id] = c
        copies = BadCopies(
            bad_copy_fraction=float(raw["bad_copy_fraction"]), order=str(order),
            copies_planned=int(raw["copies_planned"]),
            copies_delivered=int(raw["copies_delivered"]),
            by_reason={str(k): int(v) for k, v in raw["by_reason"].items()},
            copies=entries, copies_omitted_reason=None if reason is None else str(reason))
        if entries is not None:
            got: dict[str, int] = {}
            for c in entries.values():
                got[c.expected_reason] = got.get(c.expected_reason, 0) + 1
            if got != copies.by_reason:
                raise ValueError(f"bad_copies: by_reason {copies.by_reason} does not match "
                                 f"the listed copies {got}")
    extra = (dup.copies_delivered if dup else 0) + (copies.copies_delivered if copies else 0)
    if messages != events_delivered + extra:
        raise ValueError(f"messages_delivered {messages} != events_delivered "
                         f"{events_delivered} + copies delivered {extra}")
    return {"messages_delivered": messages, "duplicates": dup, "shuffle": shuffle,
            "bad_copies": copies}


def _parse_cheating(data: dict[str, Any]) -> Cheating | None:
    raw = data["cheating"]                    # KeyError: the file does not say it
    planned = float((data.get("config") or {}).get("cheater_fraction") or 0.0)
    if raw is None:
        if planned > 0:
            raise ValueError(f"cheating is null, but the run had cheater_fraction {planned}")
        return None
    out = Cheating(float(raw["cheater_fraction"]), float(raw["cheat_strength"]),
                   frozenset(str(p) for p in raw["cheaters"]), int(raw["kills_changed"]))
    if len(out.cheaters) != len(raw["cheaters"]) or not 0 < out.cheater_fraction <= 1 \
            or out.kills_changed < 0:
        raise ValueError("doubled cheaters, or a number out of range")
    return out


def _parse_wire(raw: Any, delivered_ids: set[str]) -> Wire:
    """The v8 `wire` block. It must say all of it, and not contradict itself."""
    assists = raw["assists"]
    out = Wire(str(raw["format"]), int(raw["schema_version"]), _opt_int(raw["schema_number"]),
               raw["schema_fingerprint"],
               None if assists is None else {str(k): _opt_int(v) for k, v in assists.items()},
               raw["assists_omitted_reason"])
    if out.format not in ("json", "avro"):
        raise ValueError(f"unknown format {out.format!r}")
    if ((out.schema_number is None, out.schema_fingerprint is None)
            != ((out.format == "json"),) * 2):
        raise ValueError("an Avro run has a schema number and a fingerprint, a JSON run neither")
    if out.schema_version < 2:
        if out.assists is not None:
            raise ValueError("schema version 1 has no assists")
    elif (out.assists is None) == (out.assists_omitted_reason is None):
        raise ValueError("version 2: give exactly one of assists and assists_omitted_reason")
    if strange := sorted(set(out.assists or ()) - delivered_ids):
        raise ValueError(f"assists of events that were not delivered: {strange[:3]}")
    return out


def parse_manifest(data: dict[str, Any], path: Path | str = "<memory>") -> Manifest:
    """Validate and convert a manifest dict.

    Raises:
        ManifestError: Unsupported version, missing event ids, or malformed fields.
    """
    path = Path(path)
    # v1 always wrote manifest_version; default to 1 defensively for hand-made files.
    version = data.get("manifest_version", 1)
    if version not in SUPPORTED_VERSIONS:
        raise ManifestError(
            f"{path}: manifest_version {version!r} not supported "
            f"(supported: {sorted(SUPPORTED_VERSIONS)})"
        )
    try:
        matches = data["matches"]
        run_id = str(data["run_id"])
        delivered = int(data["totals"]["events_delivered"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ManifestError(f"{path}: missing or invalid field: {exc}") from exc

    pairs: list[tuple[str, str]] = []
    for match_id, entry in matches.items():
        if "event_ids" not in entry:
            raise ManifestError(f"{path}: no event_ids (run used --no-manifest-ids)")
        pairs.extend((match_id, event_id) for event_id in entry["event_ids"])

    offsets: dict[int, OffsetRange] | None = None
    if version >= 2:
        try:
            offsets = {
                int(p): OffsetRange(int(o["min"]), int(o["max"]), int(o["count"]))
                for p, o in data["kafka_offsets"].items()
            }
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise ManifestError(f"{path}: invalid kafka_offsets: {exc}") from exc

    pacing: Pacing | None = None
    late_counts: dict[str, int] | None = None
    late_events: dict[str, LateEvent] | None = None
    omitted_reason: str | None = None
    if version >= 3:
        try:
            pacing = _parse_pacing(data["pacing"])
            late_counts = {name: int(data["late_counts"][name]) for name in BANDS}
            late_events, omitted_reason = _parse_late_events(
                data, late_counts, {event_id for _, event_id in pairs}
            )
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise ManifestError(f"{path}: invalid pacing/late_events: {exc!r}") from exc

    bad_data: BadData | None = None
    if version >= 4:
        try:
            bad_data = _parse_bad_data(data["bad_data"], {event_id for _, event_id in pairs})
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise ManifestError(f"{path}: invalid bad_data: {exc!r}") from exc

    v5: dict[str, Any] = {}
    if version >= 5:
        try:
            v5 = _parse_copies(data, {event_id for _, event_id in pairs}, delivered, bad_data)
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise ManifestError(f"{path}: invalid v5 copies: {exc!r}") from exc

    topic_id: str | None = None
    if version >= TOPIC_ID_VERSION:
        try:
            topic_id = canonical_topic_id(data.get("topic_id"))
        except ValueError as exc:
            raise ManifestError(f"{path}: a v{version} manifest must have the topic's Kafka ID "
                                f"(topic_id): {exc}") from exc

    cheating: Cheating | None = None
    if version >= 7:
        try:
            cheating = _parse_cheating(data)
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise ManifestError(f"{path}: invalid cheating: {exc!r}") from exc

    wire: Wire | None = None
    if version >= 8:
        try:
            wire = _parse_wire(data["wire"], {event_id for _, event_id in pairs})
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise ManifestError(f"{path}: invalid wire: {exc!r}") from exc

    return Manifest(
        path=path,
        version=version,
        run_id=run_id,
        seed=data.get("seed"),
        topic=data.get("topic"),
        events_delivered=delivered,
        event_pairs=tuple(pairs),
        kafka_offsets=offsets,
        pacing=pacing,
        late_counts=late_counts,
        late_events=late_events,
        late_events_omitted_reason=omitted_reason,
        bad_data=bad_data,
        topic_id=topic_id,
        cheating=cheating,
        wire=wire,
        **v5,
    )


def load_manifest(path: Path | str) -> Manifest:
    """Read and parse a manifest file.

    Raises:
        ManifestError: The file is not valid JSON or not a usable manifest.
        OSError: The file cannot be read.
    """
    path = Path(path)
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ManifestError(f"{path}: not valid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise ManifestError(f"{path}: top level must be a JSON object")
    return parse_manifest(data, path)
