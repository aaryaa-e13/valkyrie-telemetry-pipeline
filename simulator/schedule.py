"""Send planning: when each event is sent, and which events are deliberately late.

Rule: **what an event is never changes here; only when it is sent.** The
generator (simulator/generator.py) stays the single source of event content.
This module is pure: no Kafka, no clock, no sleeping. Callers pass in "now".

Two steps:

1. `retime` places the generated timeline somewhere else in time (shift) and
   optionally compresses it (`time_scale`). event_id, match_seq and all payload
   fields are untouched; only `event_time` moves.
2. `build_schedule` decides the send order. An on-time event is sent at its
   `event_time`. A late event keeps its `event_time` but is sent `delay` later,
   so it arrives after newer events (out of order), like a client that was
   offline for a while.

Lateness formula (deterministic, independent of the generator's RNG):

    digest = sha256(f"{seed}:lateness:{event_id}".encode("utf-8")).digest()
    u1, u2, u3 = the first three 8-byte big-endian integers of digest, each / 2**64
    late   = u1 < late_fraction
    band   = "very" if u2 < too_late_share else "slight"
    lo, hi = VERY_BAND if band == "very" else SLIGHT_BAND
    delay  = round((lo + u3 * (hi - lo)) * assumed_watermark_s * 1000)   # ms

`hashlib.sha256` is used on purpose. Python's built-in `hash()` is salted per
process (PYTHONHASHSEED), so it would give different answers on every run.

Because each event's lateness depends only on (seed, event_id, settings):
  * adding matches, changing pace or time_scale never changes it;
  * raising `late_fraction` only adds late events, it never un-lates one.

Phase 4 slice 5a (manifest v5, DECISIONS D4.4): extra messages and a shuffled order, each
decided per event_id with its own salt, so none of them moves an id, a lateness choice or
a bad-data choice (and raising a fraction only adds choices):

    shuffle    u = mix_uniforms(seed, "shuffle", event_id)[0]
               shuffle_ms = floor(u * shuffle_window_ms); the event is sent shuffle_ms
               later than planned (send_at moves, event_time never does). Two events whose
               planned sends are closer than the window may swap; none moves more than
               the window, and none is ever sent before its event_time.
    duplicate  u1, u2 = mix_uniforms(seed, "dup", event_id); copied iff u1 < dup_fraction.
               An exact byte copy is sent again later: realtime within dup_window_ms
               (0.5 W) after the original's send_at (u2 * window); backfill anywhere later
               in the send order (u2 * the time left to the last original send).
    bad copy   the ids come from simulator.corrupt.choose_bad_copies. An extra message
               with the same event_id and one keyed hard-rule fault, sent at the original's
               send_at, just before it (bad_first) or just after it (valid_first).
An event gets at most one extra message, and the run's v4 bad events get none
(MixConfig.no_copy_ids). Copies keep the original's delay and band; they are not late
events of their own. stream_lag_ms ignores bad copies (the job rejects them, so they
never move its watermark).

Two-phase send (Phase 4 slice 5b, D4.5; `two_phase`): an e2e harness that must put the two
copies of an id in different silver batches sends the FIRST message of every bad-copy pair
(bad_first: the bad copy; valid_first: the original), waits until the job has decided it,
then sends everything else. Only the send order changes, never a message.
"""

from __future__ import annotations

import dataclasses
import hashlib
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from simulator.events import GameEvent

# Delay bands as multiples of the assumed watermark W. The gap between them
# (0.5 W .. 2 W) is deliberate: a delay close to W would make "was it accepted?"
# depend on millisecond timing, and tests would be flaky.
SLIGHT_BAND: tuple[float, float] = (0.1, 0.5)   # late, but must still be accepted
VERY_BAND: tuple[float, float] = (2.0, 3.0)     # late enough that it may be rejected

BAND_SLIGHT = "slight"
BAND_VERY = "very"
EXPECT_KEEP = "keep"
EXPECT_MAY_DROP = "may_drop"

# Extra messages (slice 5a): PlannedSend.copy is None for the original send.
COPY_DUP = "dup"
COPY_BAD = "bad_copy"
ORDER_BAD_FIRST = "bad_first"
ORDER_VALID_FIRST = "valid_first"
BAD_COPY_ORDERS = (ORDER_BAD_FIRST, ORDER_VALID_FIRST)
DUP_REALTIME_MAX_W = 0.5        # a realtime copy follows its original within 0 .. 0.5 W
SHUFFLE_REALTIME_MAX_W = 0.1    # a realtime shuffle window above 0.1 W could break labels

_ONE_MS = timedelta(milliseconds=1)
_ONE_US = timedelta(microseconds=1)
# Same send_at: a bad_first copy, the original, a valid_first copy, then a duplicate.
_RANK = {(COPY_BAD, ORDER_BAD_FIRST): 0, (None, None): 1, (COPY_BAD, ORDER_VALID_FIRST): 2,
         (COPY_DUP, None): 3}


@dataclass(frozen=True)
class LatenessConfig:
    """Deliberate-lateness settings.

    Attributes:
        late_fraction: Share of events that are sent late (0 = feature off).
        too_late_share: Share of the late events that fall in the "very" band.
        assumed_watermark_s: The silver job's watermark W in seconds (default 60,
            WATERMARK_DELAY_S, DECISIONS D2.4). The bands are multiples of it, so
            changing this one number rescales every delay.
    """

    late_fraction: float = 0.0
    too_late_share: float = 0.2
    assumed_watermark_s: float = 60.0

    def __post_init__(self) -> None:
        errors: list[str] = []
        if not 0.0 <= self.late_fraction <= 1.0:
            errors.append("late_fraction must be between 0 and 1")
        if not 0.0 <= self.too_late_share <= 1.0:
            errors.append("too_late_share must be between 0 and 1")
        if not self.assumed_watermark_s > 0:
            errors.append("assumed_watermark_s must be > 0")
        if errors:
            raise ValueError("invalid lateness config: " + "; ".join(errors))


@dataclass(frozen=True)
class MixConfig:
    """Duplicates, shuffle and bad copies for one run (slice 5a; all off by default).

    Attributes:
        dup_fraction: Share of events sent twice (an exact byte copy).
        dup_window_ms: Realtime: a copy follows its original within [0, this]. None:
            backfill, the copy goes anywhere later in the send order.
        shuffle_window_ms: Each event is sent up to this much later than planned.
        bad_copy_ids: Events that get a bad copy (simulator.corrupt.choose_bad_copies).
        bad_copy_order: "bad_first" or "valid_first".
        no_copy_ids: Events that never get a duplicate (the run's v4 bad events).
    """

    dup_fraction: float = 0.0
    dup_window_ms: int | None = None
    shuffle_window_ms: int = 0
    bad_copy_ids: frozenset[str] = frozenset()
    bad_copy_order: str = ORDER_BAD_FIRST
    no_copy_ids: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        errors: list[str] = []
        if not 0.0 <= self.dup_fraction <= 1.0:
            errors.append("dup_fraction must be between 0 and 1")
        if self.dup_window_ms is not None and self.dup_window_ms < 0:
            errors.append("dup_window_ms must be >= 0")
        if self.shuffle_window_ms < 0:
            errors.append("shuffle_window_ms must be >= 0")
        if self.bad_copy_order not in BAD_COPY_ORDERS:
            errors.append(f"bad_copy_order must be one of {list(BAD_COPY_ORDERS)}")
        if self.bad_copy_ids & self.no_copy_ids:
            errors.append("an event with a bad copy cannot be a v4 bad event")
        if errors:
            raise ValueError("invalid mix config: " + "; ".join(errors))


def mix_uniforms(seed: int, tag: str, event_id: str) -> tuple[float, float]:
    """Two deterministic numbers in [0, 1) for one event and one feature (tag)."""
    digest = hashlib.sha256(f"{seed}:{tag}:{event_id}".encode()).digest()
    return (int.from_bytes(digest[0:8], "big") / 2**64,
            int.from_bytes(digest[8:16], "big") / 2**64)


def shuffle_offset_ms(seed: int, event_id: str, window_ms: int) -> int:
    """How much later than planned the event is sent: 0 <= result < window (0: off)."""
    if window_ms <= 0:
        return 0
    return int(mix_uniforms(seed, "shuffle", event_id)[0] * window_ms)


def dup_position(seed: int, event_id: str, dup_fraction: float) -> float | None:
    """None when the event is not duplicated, else where its copy goes, in [0, 1)."""
    u_dup, u_pos = mix_uniforms(seed, "dup", event_id)
    return u_pos if u_dup < dup_fraction else None


@dataclass(frozen=True, slots=True)
class PlannedSend:
    """One event plus the plan for sending it.

    Attributes:
        event: The event, unchanged.
        delay_ms: Planned delay after `event_time` (0 = on time).
        band: None (on time), "slight" or "very".
        send_at: `event_time + delay`. Realtime pace waits for this moment;
            backfill pace only uses it for ordering.
        stream_lag_ms: How far the newest `event_time` sent *before* this event
            is ahead of this event's `event_time` (0 if nothing newer was sent).
            This, not the delay, is what a watermark actually compares. It is
            never larger than `delay_ms`.
        expected: "keep" (the pipeline must accept it) or "may_drop" (a
            watermark of `assumed_watermark_s` is allowed, not obliged, to
            reject it).
        copy: None for the original send; "dup" (an exact copy) or "bad_copy" (the
            same event_id with one keyed fault) for an extra message (slice 5a).
        shuffle_ms: How much later than planned the original was sent (shuffle; 0 for
            copies and when shuffle is off).
    """

    event: GameEvent
    delay_ms: int
    band: str | None
    send_at: datetime
    stream_lag_ms: int
    expected: str
    copy: str | None = None
    shuffle_ms: int = 0


def _require_aware(name: str, value: datetime) -> None:
    if value.tzinfo is None:
        raise ValueError(f"{name} must be timezone-aware")


def _scaled_offset_ms(event_time: datetime, ref_start: datetime, time_scale: float) -> int:
    """Offset of an event from the timeline start, compressed and rounded to whole ms."""
    offset_us = (event_time - ref_start) // _ONE_US
    if offset_us < 0:
        raise ValueError("event_time is before ref_start; pass the start_time used to generate")
    return round(offset_us / (1000.0 * time_scale))


def retime(
    events: Sequence[GameEvent],
    *,
    ref_start: datetime,
    new_start: datetime,
    time_scale: float = 1.0,
) -> list[GameEvent]:
    """Move (and optionally compress) the timeline. Only `event_time` changes.

    new event_time = new_start + (event_time - ref_start) / time_scale,
    with the offset rounded to whole milliseconds (the wire format has
    millisecond precision).

    `duration_s` is deliberately NOT scaled: it is game-clock data ("this match
    lasted 30 minutes"), not a timestamp.

    Args:
        events: Events as generated with `ref_start`.
        ref_start: The start_time that was passed to `generate_events`.
        new_start: Where the timeline should start now.
        time_scale: > 0. 10 means ten times faster (gaps are divided by 10).

    Returns:
        New event objects sorted by (event_time, match_id, match_seq), the same
        rule as `generate_events`. Each match's events stay in match_seq order.
    """
    _require_aware("ref_start", ref_start)
    _require_aware("new_start", new_start)
    if not time_scale > 0:
        raise ValueError("time_scale must be > 0")
    retimed = []
    for e in events:
        offset_ms = _scaled_offset_ms(e.event_time, ref_start, time_scale)
        retimed.append(dataclasses.replace(e, event_time=new_start + offset_ms * _ONE_MS))
    retimed.sort(key=lambda e: (e.event_time, e.match_id, e.match_seq))
    return retimed


def backfill_start(
    events: Sequence[GameEvent],
    *,
    ref_start: datetime,
    now: datetime,
    time_scale: float = 1.0,
) -> datetime:
    """Start time that puts the *last* event at or just before `now`.

    Use the result as `new_start` in `retime` (with the same `time_scale`):
    every event_time is then in the past, like replaying history.

    `now` is rounded down to a whole millisecond first, so rounding can never
    push the last event past the real `now`. With no events, returns that
    rounded `now`.
    """
    _require_aware("ref_start", ref_start)
    _require_aware("now", now)
    if not time_scale > 0:
        raise ValueError("time_scale must be > 0")
    now_ms = now.replace(microsecond=now.microsecond // 1000 * 1000)
    if not events:
        return now_ms
    span_ms = max(_scaled_offset_ms(e.event_time, ref_start, time_scale) for e in events)
    return now_ms - span_ms * _ONE_MS


def lateness_uniforms(seed: int, event_id: str) -> tuple[float, float, float]:
    """Three deterministic numbers in [0, 1) for one event (see module docstring)."""
    digest = hashlib.sha256(f"{seed}:lateness:{event_id}".encode()).digest()
    u1, u2, u3 = (int.from_bytes(digest[i:i + 8], "big") / 2**64 for i in (0, 8, 16))
    return u1, u2, u3


def plan_delay(seed: int, event_id: str, lateness: LatenessConfig) -> tuple[int, str | None]:
    """Decide one event's planned delay.

    Returns:
        (delay_ms, band): (0, None) for an on-time event, otherwise the delay in
        milliseconds and "slight" or "very".
    """
    u_late, u_band, u_delay = lateness_uniforms(seed, event_id)
    if u_late >= lateness.late_fraction:
        return 0, None
    band = BAND_VERY if u_band < lateness.too_late_share else BAND_SLIGHT
    lo, hi = VERY_BAND if band == BAND_VERY else SLIGHT_BAND
    delay_ms = round((lo + u_delay * (hi - lo)) * lateness.assumed_watermark_s * 1000)
    return delay_ms, band


def build_schedule(
    events: Sequence[GameEvent], seed: int, lateness: LatenessConfig,
    mix: MixConfig | None = None,
) -> list[PlannedSend]:
    """Plan the send order for a run.

    Args:
        events: Events with their final event_times (after `retime`).
        seed: The run's seed (feeds the lateness hash, not the generator RNG).
        lateness: Lateness settings; `late_fraction=0` gives the plain
            event_time order with no delays.
        mix: Duplicates, shuffle and bad copies (slice 5a); None = all off.

    Returns:
        Planned sends sorted by (send_at, event_time, match_id, match_seq, copy rank).
        Every input event appears once as an original (copy None): none dropped, none
        repeated. With `mix`, the extra messages appear too (copy "dup" or "bad_copy").
    """
    mix = mix or MixConfig()
    # (send_at, event, delay_ms, band, copy, shuffle_ms, rank)
    drafts: list[tuple[datetime, GameEvent, int, str | None, str | None, int, int]] = []
    for e in events:
        delay_ms, band = plan_delay(seed, e.event_id, lateness)
        shuffle_ms = shuffle_offset_ms(seed, e.event_id, mix.shuffle_window_ms)
        send_at = e.event_time + (delay_ms + shuffle_ms) * _ONE_MS
        drafts.append((send_at, e, delay_ms, band, None, shuffle_ms, _RANK[(None, None)]))
        if e.event_id in mix.bad_copy_ids:
            drafts.append((send_at, e, delay_ms, band, COPY_BAD, 0,
                           _RANK[(COPY_BAD, mix.bad_copy_order)]))
    if mix.dup_fraction > 0 and drafts:
        last = max(d[0] for d in drafts)
        skip = mix.no_copy_ids | mix.bad_copy_ids        # at most one extra message each
        for send_at, e, delay_ms, band, copy, _, _ in list(drafts):
            if copy is not None or e.event_id in skip:
                continue
            pos = dup_position(seed, e.event_id, mix.dup_fraction)
            if pos is None:
                continue
            if mix.dup_window_ms is not None:
                at = send_at + round(pos * mix.dup_window_ms) * _ONE_MS
            else:
                at = send_at + (last - send_at) * pos
            drafts.append((at, e, delay_ms, band, COPY_DUP, 0, _RANK[(COPY_DUP, None)]))
    drafts.sort(key=lambda d: (d[0], d[1].event_time, d[1].match_id, d[1].match_seq, d[6]))

    planned: list[PlannedSend] = []
    newest_sent: datetime | None = None
    for send_at, e, delay_ms, band, copy, shuffle_ms, _ in drafts:
        lag_ms = 0
        if newest_sent is not None and newest_sent > e.event_time:
            lag_ms = (newest_sent - e.event_time) // _ONE_MS
        planned.append(PlannedSend(
            event=e,
            delay_ms=delay_ms,
            band=band,
            send_at=send_at,
            stream_lag_ms=lag_ms,
            # Decided by the band (the planned delay), not by stream_lag_ms. A very
            # late event with a small lag is only safe if nothing newer overtakes
            # it on the way to Kafka, which async sending cannot promise.
            expected=EXPECT_MAY_DROP if band == BAND_VERY else EXPECT_KEEP,
            copy=copy,
            shuffle_ms=shuffle_ms,
        ))
        # A bad copy is rejected by the job, so it never moves the watermark.
        if copy != COPY_BAD and (newest_sent is None or e.event_time > newest_sent):
            newest_sent = e.event_time
    return planned


def shuffle_stats(plan: Sequence[PlannedSend]) -> dict[str, int]:
    """What the shuffle did to the originals (REPORTED in manifest v5): `moved` = how
    many originals sit at another place in the send order than without the shuffle,
    `max_shift_ms` = the largest delay it added."""
    originals = [p for p in plan if p.copy is None]
    unshuffled = sorted(originals, key=lambda p: (
        p.send_at - p.shuffle_ms * _ONE_MS, p.event.event_time, p.event.match_id,
        p.event.match_seq))
    moved = sum(1 for a, b in zip(originals, unshuffled, strict=True)
                if a.event.event_id != b.event.event_id)
    return {"moved": moved, "max_shift_ms": max((p.shuffle_ms for p in originals), default=0)}


def two_phase(plan: Sequence[PlannedSend],
              order: str) -> tuple[list[PlannedSend], list[PlannedSend]]:
    """Split a plan for the two-phase send: (first, rest), each in plan order.

    `first` holds the first message of every bad-copy pair: the bad copy (bad_first) or
    the original (valid_first). `rest` holds every other message. Together they are the
    plan, each message once.

    Raises:
        ValueError: an unknown order, or a plan without bad copies.
    """
    if order not in BAD_COPY_ORDERS:
        raise ValueError(f"bad_copy_order must be one of {list(BAD_COPY_ORDERS)}, got {order!r}")
    paired = {p.event.event_id for p in plan if p.copy == COPY_BAD}
    if not paired:
        raise ValueError("a two-phase send needs bad copies (bad_copy_fraction > 0)")

    def is_first(p: PlannedSend) -> bool:
        if order == ORDER_BAD_FIRST:
            return p.copy == COPY_BAD
        return p.copy is None and p.event.event_id in paired

    return [p for p in plan if is_first(p)], [p for p in plan if not is_first(p)]
