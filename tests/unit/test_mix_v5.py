"""Phase 4 slice 5a (DECISIONS D4.4): duplicates, shuffle and bad copies; manifest v5.

Plan docs/plans/phase4-plan.md section 9. Pure tests: the schedule, the bad-copy chooser,
the config, the simulator run with a fake producer, the v5 writer and reader, the R10c
bad-copy part, the orchestrator's R0 and SUMMARY, C6 in verify, and smoke-mixed's config.
"""

from __future__ import annotations

import ast
import copy as cp
import dataclasses
import json
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from common.manifest_reader import ManifestError, load_manifest, parse_manifest
from e2e.orchestrator import MODES, copies_summary, rule_verdicts, summarize_verify
from simulator import corrupt
from simulator import manifest as mf
from simulator.config import PACE_BACKFILL, SimulatorConfig, load_config
from simulator.events import GameEvent
from simulator.generator import generate_events, max_timeline_span_ms
from simulator.main import parse_args, prepare_run, run
from simulator.manifest import event_ids_checksum
from simulator.producer import DeliveryTracker, PartitionOffsets
from simulator.schedule import (
    COPY_BAD,
    COPY_DUP,
    ORDER_BAD_FIRST,
    ORDER_VALID_FIRST,
    LatenessConfig,
    MixConfig,
    PlannedSend,
    build_schedule,
    shuffle_stats,
)
from streaming import oracle_dlq as od

NOW = datetime(2026, 11, 15, 9, 30, 0, 123456, tzinfo=UTC)
START = datetime(2026, 11, 28, 12, 0, 0, tzinfo=UTC)
# Same pin as tests/unit/test_prepare_run.py (seed 42, 2 matches, default config).
SEED_42_CHECKSUM = "811087b5b6bfadeb5df774b5880ed49126daeaa959066446d4974be729d19261"
MIXED = MODES["mixed"]["config"]


def _cfg(**kw: object) -> SimulatorConfig:
    base: dict[str, object] = {"seed": 42, "num_matches": 2, "message_format": "json"}
    base.update(kw)
    return SimulatorConfig(**base)  # type: ignore[arg-type]


def _events(num_matches: int = 6, seed: int = 42) -> list[GameEvent]:
    return generate_events(_cfg(seed=seed, num_matches=num_matches), START)


def _originals(plan: list[PlannedSend]) -> list[PlannedSend]:
    return [p for p in plan if p.copy is None]


# --- the schedule -------------------------------------------------------------------------

def test_no_mix_gives_the_old_plan() -> None:
    events = _events()
    old = build_schedule(events, 42, LatenessConfig(late_fraction=0.3))
    assert build_schedule(events, 42, LatenessConfig(late_fraction=0.3), MixConfig()) == old
    assert all(p.copy is None and p.shuffle_ms == 0 for p in old)


@pytest.mark.parametrize("overrides", [
    {"dup_fraction": 0.3},
    {"shuffle_window_s": 5.0},
    {"bad_copy_fraction": 0.2, "bad_copy_order": "valid_first"},
    {"dup_fraction": 1.0, "shuffle_window_s": 30.0, "bad_copy_fraction": 0.5},
    {"pace": "realtime", "dup_fraction": 0.5, "shuffle_window_s": 6.0},
])
def test_mixing_never_changes_the_ids_and_every_event_is_sent_once(
        overrides: dict[str, object]) -> None:
    _, plan = prepare_run(_cfg(**overrides), now=NOW)
    originals = _originals(plan)
    assert len(originals) == 109
    assert event_ids_checksum(p.event.event_id for p in originals) == SEED_42_CHECKSUM
    extra = Counter(p.event.event_id for p in plan if p.copy is not None)
    assert set(extra.values()) <= {1}                     # at most one extra message each


def test_the_plan_is_deterministic_and_lateness_is_untouched() -> None:
    cfg = _cfg(dup_fraction=0.3, shuffle_window_s=5.0, bad_copy_fraction=0.2,
               late_fraction=0.3)
    _, a = prepare_run(cfg, now=NOW)
    _, b = prepare_run(cfg, now=NOW)
    assert a == b
    _, plain = prepare_run(_cfg(late_fraction=0.3), now=NOW)
    choice = {p.event.event_id: (p.delay_ms, p.band, p.expected) for p in plain}
    assert {p.event.event_id: (p.delay_ms, p.band, p.expected) for p in _originals(a)} == choice


def test_raising_a_fraction_only_adds_copies() -> None:
    events = _events(num_matches=20)
    picked = []
    for f in (0.0, 0.1, 0.3, 0.6, 1.0):
        plan = build_schedule(events, 7, LatenessConfig(), MixConfig(dup_fraction=f))
        picked.append({p.event.event_id for p in plan if p.copy == COPY_DUP})
    assert picked[0] == set() and picked[-1] == {e.event_id for e in events}
    assert all(a <= b for a, b in zip(picked, picked[1:], strict=False))
    share = len(picked[2]) / len(events)
    assert 0.2 < share < 0.4, share                           # about 30 % of ~1000 events


def test_a_duplicate_is_the_same_event_sent_later() -> None:
    events = _events()
    for window in (None, 30_000):
        plan = build_schedule(events, 42, LatenessConfig(),
                              MixConfig(dup_fraction=0.5, dup_window_ms=window))
        first = {p.event.event_id: (i, p) for i, p in reversed(list(enumerate(plan)))
                 if p.copy is None}
        last_send = max(p.send_at for p in _originals(plan))
        dups = [(i, p) for i, p in enumerate(plan) if p.copy == COPY_DUP]
        assert dups
        for i, d in dups:
            j, o = first[d.event.event_id]
            assert d.event is o.event and i > j                 # the same bytes, sent after
            assert o.send_at <= d.send_at
            if window is None:
                assert d.send_at <= last_send                  # backfill: within the run
            else:
                assert d.send_at - o.send_at <= timedelta(milliseconds=window)


def test_the_shuffle_moves_no_event_more_than_its_window() -> None:
    events = _events(num_matches=10)
    window = 5_000
    plain = {p.event.event_id: p for p in build_schedule(events, 3, LatenessConfig())}
    plan = build_schedule(events, 3, LatenessConfig(), MixConfig(shuffle_window_ms=window))
    for p in plan:
        assert 0 <= p.shuffle_ms < window
        assert p.send_at - plain[p.event.event_id].send_at == timedelta(milliseconds=p.shuffle_ms)
        assert p.send_at >= p.event.event_time                  # never sent before it happens
    stats = shuffle_stats(plan)
    assert stats["moved"] > 0 and stats["max_shift_ms"] < window
    assert shuffle_stats(list(plain.values())) == {"moved": 0, "max_shift_ms": 0}


@pytest.mark.parametrize("order", [ORDER_BAD_FIRST, ORDER_VALID_FIRST])
def test_a_bad_copy_sits_right_before_or_after_its_original(order: str) -> None:
    events = _events()
    ids = frozenset(corrupt.choose_bad_copies(events, 42, 0.3))
    plan = build_schedule(events, 42, LatenessConfig(),
                          MixConfig(dup_fraction=0.5, bad_copy_ids=ids, bad_copy_order=order))
    assert {p.event.event_id for p in plan if p.copy == COPY_BAD} == ids
    assert not ids & {p.event.event_id for p in plan if p.copy == COPY_DUP}   # one extra each
    for i, p in enumerate(plan):
        if p.copy != COPY_BAD:
            continue
        other = plan[i + 1] if order == ORDER_BAD_FIRST else plan[i - 1]
        assert other.event.event_id == p.event.event_id and other.copy is None
        assert other.send_at == p.send_at


def test_stream_lag_ignores_bad_copies() -> None:
    events = _events()
    ids = frozenset(corrupt.choose_bad_copies(events, 42, 0.5))
    lag = {p.event.event_id: p.stream_lag_ms
           for p in build_schedule(events, 42, LatenessConfig(late_fraction=0.4))}
    plan = build_schedule(events, 42, LatenessConfig(late_fraction=0.4),
                          MixConfig(bad_copy_ids=ids))
    assert {p.event.event_id: p.stream_lag_ms for p in _originals(plan)} == lag


def test_mix_config_refuses_bad_values() -> None:
    for kw in ({"dup_fraction": 1.5}, {"dup_window_ms": -1}, {"shuffle_window_ms": -1},
               {"bad_copy_order": "sideways"},
               {"bad_copy_ids": frozenset({"a"}), "no_copy_ids": frozenset({"a"})}):
        with pytest.raises(ValueError, match="invalid mix config"):
            MixConfig(**kw)  # type: ignore[arg-type]


# --- bad copies ---------------------------------------------------------------------------

def test_bad_copies_are_keyed_rejections_of_the_same_event() -> None:
    events = _events(num_matches=10)
    by_id = {e.event_id: e for e in events}
    copies = corrupt.bad_copy_run(events, 42, 0.4)
    assert copies and set(copies) == set(corrupt.choose_bad_copies(events, 42, 0.4))
    assert {b.kind for b in copies.values()} <= set(corrupt.BAD_COPY_KINDS)
    assert len({b.kind for b in copies.values()}) >= 4                    # a varied run
    for eid, b in copies.items():
        e = by_id[eid]
        assert (b.expected.cls, b.expected.key_kind, b.sent_event_id) == (
            corrupt.DLQ, corrupt.KEY_ID, eid)
        sent = json.loads(b.value)
        assert sent["event_id"] == eid and sent["event_time"] == json.loads(
            e.to_json_bytes())["event_time"]                       # time never touched
        assert b.value != e.to_json_bytes()


def test_bad_copy_choice_excludes_v4_bad_events_and_only_grows() -> None:
    events = _events(num_matches=10)
    bad = set(corrupt.choose(events, 42, 0.3, corrupt.KINDS))
    copies = corrupt.choose_bad_copies(events, 42, 0.3, exclude=bad)
    assert copies and not set(copies) & bad
    assert corrupt.choose_bad_copies(events, 42, 0.0) == {}
    small, big = (set(corrupt.choose_bad_copies(events, 42, f)) for f in (0.1, 0.5))
    assert small <= big
    with pytest.raises(ValueError):
        corrupt.choose_bad_copies(events, 42, 1.1)


# --- config and CLI -----------------------------------------------------------------------

def test_config_defaults_validation_and_mix() -> None:
    c = SimulatorConfig()
    assert (c.dup_fraction, c.shuffle_window_s, c.bad_copy_fraction, c.bad_copy_order) == (
        0.0, 0.0, 0.0, "bad_first")
    for kw in ({"dup_fraction": -0.1}, {"bad_copy_fraction": 2.0}, {"shuffle_window_s": -1.0},
               {"bad_copy_order": "x"},
               {"pace": "realtime", "assumed_watermark_s": 60.0, "shuffle_window_s": 6.5}):
        with pytest.raises(ValueError, match="invalid simulator config"):
            SimulatorConfig(**kw)  # type: ignore[arg-type]
    SimulatorConfig(pace="realtime", assumed_watermark_s=60.0, shuffle_window_s=6.0)
    SimulatorConfig(shuffle_window_s=600.0)                    # backfill: (b) covers any order
    events = _events()
    rt = _cfg(pace="realtime", assumed_watermark_s=60.0, dup_fraction=0.2,
              bad_fraction=0.2, bad_copy_fraction=0.3, bad_copy_order="valid_first").mix(events)
    assert rt.dup_window_ms == 30_000 and rt.bad_copy_order == ORDER_VALID_FIRST
    assert rt.no_copy_ids and rt.bad_copy_ids and not rt.no_copy_ids & rt.bad_copy_ids
    assert _cfg(dup_fraction=0.2).mix(events).dup_window_ms is None       # backfill


def test_cli_flags() -> None:
    a = parse_args(["--dup-fraction", "0.05", "--shuffle-window-s", "5",
                    "--bad-copy-fraction", "0.1", "--bad-copy-order", "valid_first"])
    assert (a.dup_fraction, a.shuffle_window_s, a.bad_copy_fraction, a.bad_copy_order) == (
        0.05, 5.0, 0.1, "valid_first")
    with pytest.raises(SystemExit):
        parse_args(["--bad-copy-order", "sideways"])


# --- the simulator run, end to end with a fake producer ------------------------------------

class _Msg:
    def __init__(self, p: int, o: int) -> None:
        self._p, self._o = p, o

    def partition(self) -> int:
        return self._p

    def offset(self) -> int:
        return self._o


class _Err:
    def retriable(self) -> bool:
        return False

    def __str__(self) -> str:
        return "broker said no"


class _CopyProducer:
    """EventProducer stand-in: records (event, value, copy) and acks partition 0, next
    offset; `fail_copies` makes every copy fail."""

    last: _CopyProducer | None = None
    fail_copies = False

    def __init__(self, *args: object, **kwargs: object) -> None:
        self.sent: list[tuple[GameEvent, bytes | None, str | None]] = []
        self.tracker = DeliveryTracker()
        _CopyProducer.last = self

    def check_topic(self) -> int:
        return 6

    def topic_id(self) -> str:
        return "F_rleh6QQ-G9C3_3-lxn9w"

    def send(self, event: GameEvent, value: bytes | None = None,
             copy: str | None = None) -> None:
        self.sent.append((event, value, copy))
        if copy is not None and self.fail_copies:
            self.tracker.on_delivery(event.event_id, event.match_id, _Err(), None,  # type: ignore[arg-type]
                                     copy=copy)
            return
        self.tracker.on_delivery(event.event_id, event.match_id, None,
                                 _Msg(0, len(self.sent) - 1), copy=copy)  # type: ignore[arg-type]

    def poll(self, timeout_s: float) -> None:
        return None

    def flush(self, timeout_s: float) -> int:
        return 0


def _run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, **kw: object) -> tuple[int, Any]:
    monkeypatch.setattr("simulator.main.EventProducer", _CopyProducer)
    cfg = _cfg(manifest_dir=str(tmp_path), **kw)
    code = run(cfg, clock=lambda: NOW)
    return code, _CopyProducer.last


def test_a_mixed_run_sends_the_copies_and_writes_manifest_v5(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _CopyProducer.fail_copies = False
    code, fake = _run(monkeypatch, tmp_path, dup_fraction=0.3, shuffle_window_s=5.0,
                      bad_copy_fraction=0.2, bad_fraction=0.1, late_fraction=0.2)
    assert code == 0
    (path,) = tmp_path.glob("run_*.json")
    raw = json.loads(path.read_text())
    m = load_manifest(path)
    assert m.version == 8 and m.events_delivered == 109
    assert m.messages_delivered == len(fake.sent) == raw["totals"]["messages_delivered"]
    assert event_ids_checksum(m.event_ids) == SEED_42_CHECKSUM      # unique ids, unchanged
    assert m.duplicates is not None and m.duplicates.ids is not None
    assert m.bad_copies is not None and m.bad_copies.copies is not None
    assert m.shuffle is not None and m.shuffle.window_s == 5.0 and m.shuffle.moved > 0
    n_dup, n_bad = len(m.duplicates.ids), len(m.bad_copies.copies)
    assert n_dup and n_bad and m.copy_messages == n_dup + n_bad
    assert m.duplicates.copies_delivered == m.duplicates.copies_planned == n_dup
    # The bytes: a duplicate is the original's bytes; a bad copy is its corrupted value.
    first: dict[str, bytes | None] = {}
    for e, v, c in fake.sent:
        if c is None:
            first[e.event_id] = v
    for e, v, c in fake.sent:
        if c == COPY_DUP:
            assert v == first[e.event_id] and e.event_id in m.duplicates.ids
    by_offset = {i: (e, v, c) for i, (e, v, c) in enumerate(fake.sent)}
    for b in m.bad_copy_entries:
        e, v, c = by_offset[b.kafka_offset]
        assert c == COPY_BAD and e.event_id == b.event_id and v is not None
        assert json.loads(v)["event_id"] == b.event_id and b.expects_dlq_row
        assert b.dlq_key == f"id:{b.event_id}"
    # v4 bad events get no copies; late events are listed once (copies are not late).
    assert m.bad_data is not None and m.bad_data.bad_events is not None
    assert not set(m.bad_data.bad_events) & (set(m.duplicates.ids) | set(m.bad_copies.copies))
    assert m.late_events is not None
    assert len(raw["late_events"]) == len(m.late_events) == sum(m.late_counts.values())


def test_a_failed_copy_fails_the_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _CopyProducer.fail_copies = True
    try:
        code, fake = _run(monkeypatch, tmp_path, dup_fraction=0.3)
    finally:
        _CopyProducer.fail_copies = False
    assert code == 1
    assert fake.tracker.copies_failed[COPY_DUP] and not fake.tracker.failed_ids
    assert fake.tracker.messages_delivered == len(fake.tracker.delivered_ids) == 109


def test_the_tracker_keeps_copies_apart() -> None:
    t = DeliveryTracker(offsets_for=frozenset({"a"}))
    t.on_delivery("a", "m", None, _Msg(0, 1))  # type: ignore[arg-type]
    t.on_delivery("a", "m", None, _Msg(0, 2), copy=COPY_DUP)  # type: ignore[arg-type]
    t.on_delivery("b", "m", None, _Msg(1, 3))  # type: ignore[arg-type]
    t.on_delivery("b", "m", None, _Msg(1, 4), copy=COPY_BAD)  # type: ignore[arg-type]
    t.on_delivery("c", "m", _Err(), None, copy=COPY_DUP)  # type: ignore[arg-type]
    assert t.delivered_ids == ["a", "b"] and t.failed_ids == []
    assert dict(t.copies_delivered) == {COPY_DUP: ["a"], COPY_BAD: ["b"]}
    assert dict(t.copies_failed) == {COPY_DUP: ["c"]}
    assert t.message_offsets == {"a": (0, 1)} and t.copy_offsets == {"b": (1, 4)}
    assert t.messages_delivered == 4
    assert {p: (o.min, o.max, o.count) for p, o in t.offsets_by_partition.items()} == {
        0: (1, 2, 2), 1: (3, 4, 2)}


# --- manifest v5: writer and reader --------------------------------------------------------

def _v5(include_ids: bool = True, order: str = ORDER_BAD_FIRST) -> dict[str, Any]:
    cfg = _cfg(dup_fraction=0.4, shuffle_window_s=5.0, bad_copy_fraction=0.3,
               bad_copy_order=order)
    _, plan = prepare_run(cfg, now=NOW)
    events = [p.event for p in _originals(plan)]
    copies = corrupt.bad_copy_run(events, cfg.seed, cfg.bad_copy_fraction)
    offsets = {}
    acked: dict[str, list[str]] = {COPY_DUP: [], COPY_BAD: []}
    for i, p in enumerate(plan):
        if p.copy is not None:
            acked[p.copy].append(p.event.event_id)
        if p.copy == COPY_BAD:
            offsets[p.event.event_id] = (0, i)
    return mf.build_manifest(
        run_id="v5", config=cfg.public_dict(), topic_id="F_rleh6QQ-G9C3_3-lxn9w",
        start_time=START, events=events,
        delivered_ids=[e.event_id for e in events], failed_ids=[],
        partitions_by_match={e.match_id: {0} for e in events},
        offsets_by_partition={0: PartitionOffsets(0, len(plan) - 1, len(plan))},
        include_event_ids=include_ids, planned=plan, copies_delivered=acked,
        bad_copies=copies, bad_copy_offsets=offsets)


def test_v5_round_trip() -> None:
    raw = _v5()
    assert raw["manifest_version"] == 8      # the writer is v8; the copies are as in v5
    m = parse_manifest(json.loads(json.dumps(raw)))
    assert m.messages_delivered == raw["totals"]["messages_delivered"] > m.events_delivered
    assert m.duplicates is not None and m.duplicates.ids is not None
    assert m.duplicates.copy_window == "anywhere later in the send order"
    assert m.bad_copies is not None and m.bad_copies.order == ORDER_BAD_FIRST
    assert sum(m.bad_copies.by_reason.values()) == len(m.bad_copy_entries)
    assert m.copy_messages == len(m.duplicates.ids) + len(m.bad_copy_entries)
    assert all(c.expected_reason in {"bad_patch_format", "bad_enum", "out_of_range",
                                     "unsupported_schema_version", "unknown_event_type"}
               for c in m.bad_copy_entries)
    vf = parse_manifest(json.loads(json.dumps(_v5(order=ORDER_VALID_FIRST))))
    assert vf.bad_copy_entries and not any(c.expects_dlq_row for c in vf.bad_copy_entries)
    assert all(e["expected_dlq_key"] is None
               for e in _v5(order=ORDER_VALID_FIRST)["bad_copies"]["copies"])


def test_v5_lists_can_be_left_out_and_then_verify_refuses() -> None:
    raw = _v5(include_ids=False)
    assert raw["duplicates"]["ids"] is None and raw["duplicates"]["ids_omitted_reason"]
    assert raw["bad_copies"]["copies"] is None
    raw["matches"] = _v5()["matches"]                # the reader needs the event ids
    m = parse_manifest(raw)
    assert m.bad_list_missing and m.duplicates is not None and m.duplicates.ids is None


def test_v5_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mf, "MAX_COPIES_LISTED", 2)
    raw = _v5()
    assert raw["duplicates"]["ids_omitted_reason"] == mf.OMITTED_TOO_MANY_COPIES
    assert raw["bad_copies"]["copies_omitted_reason"] == mf.OMITTED_TOO_MANY_COPIES


def test_the_writer_refuses_a_delivered_bad_copy_without_its_offset() -> None:
    cfg = _cfg(bad_copy_fraction=0.3)
    _, plan = prepare_run(cfg, now=NOW)
    events = [p.event for p in _originals(plan)]
    copies = corrupt.bad_copy_run(events, cfg.seed, cfg.bad_copy_fraction)
    with pytest.raises(ValueError, match="no recorded offset"):
        mf.build_manifest(
            run_id="x", config=cfg.public_dict(), topic_id="F_rleh6QQ-G9C3_3-lxn9w",
            start_time=START, events=events,
            delivered_ids=[e.event_id for e in events], failed_ids=[],
            partitions_by_match={}, planned=plan,
            copies_delivered={COPY_BAD: list(copies)}, bad_copies=copies, bad_copy_offsets={})


def _break(raw: dict[str, Any], how: str) -> dict[str, Any]:
    d = cp.deepcopy(raw)
    copies = d["bad_copies"]["copies"]
    if how == "fewer_messages":
        d["totals"]["messages_delivered"] = d["totals"]["events_delivered"] - 1
    elif how == "sum":
        d["totals"]["messages_delivered"] += 1
    elif how == "dup_not_delivered":
        d["duplicates"]["ids"][0] = "not-an-id"
    elif how == "dup_twice":
        d["duplicates"]["ids"].append(d["duplicates"]["ids"][0])
    elif how == "ids_and_reason":
        d["duplicates"]["ids_omitted_reason"] = "no_event_ids"
    elif how == "copy_not_delivered":
        copies[0]["event_id"] = "not-an-id"
    elif how == "copy_twice":
        copies.append(dict(copies[0], kafka_offset=10**6))
    elif how == "shared_offset":
        copies[1]["kafka_offset"] = copies[0]["kafka_offset"]
    elif how == "order":
        copies[0]["order"] = ORDER_VALID_FIRST
    elif how == "dlq_key":
        copies[0]["expected_dlq_key"] = None
    elif how == "by_reason":
        d["bad_copies"]["by_reason"] = {"bad_enum": 999}
    elif how == "unknown_order":
        d["bad_copies"]["order"] = "sideways"
    elif how == "shuffle":
        d["shuffle"]["max_shift_ms"] = 10**6
    elif how == "missing_key":
        del d["duplicates"]
    return d


@pytest.mark.parametrize("how", [
    "fewer_messages", "sum", "dup_not_delivered", "dup_twice", "ids_and_reason",
    "copy_not_delivered", "copy_twice", "shared_offset", "order", "dlq_key", "by_reason",
    "unknown_order", "shuffle", "missing_key"])
def test_the_reader_refuses_inconsistent_v5(how: str) -> None:
    raw = json.loads(json.dumps(_v5()))
    parse_manifest(cp.deepcopy(raw))                          # the untouched one reads
    with pytest.raises(ManifestError, match="invalid v5 copies"):
        parse_manifest(_break(raw, how))


def test_the_reader_refuses_a_bad_copy_of_a_v4_bad_event() -> None:
    cfg = _cfg(bad_fraction=0.3)
    _, plan = prepare_run(cfg, now=NOW)
    events = [p.event for p in plan]
    bad = corrupt.corrupt_run(events, cfg.seed, cfg.bad_fraction, cfg.enabled_bad_kinds())
    raw = mf.build_manifest(
        run_id="x", config=cfg.public_dict(), topic_id="F_rleh6QQ-G9C3_3-lxn9w",
        start_time=START, events=events,
        delivered_ids=[e.event_id for e in events], failed_ids=[],
        partitions_by_match={e.match_id: {0} for e in events},
        offsets_by_partition={0: PartitionOffsets(0, len(events), len(events) + 1)},
        planned=plan, bad=bad,
        bad_offsets={e.event_id: (0, i) for i, e in enumerate(events) if e.event_id in bad})
    eid = next(iter(bad))
    raw["totals"]["messages_delivered"] += 1
    raw["bad_copies"] = {
        "bad_copy_fraction": 0.1, "order": ORDER_BAD_FIRST, "copies_planned": 1,
        "copies_delivered": 1, "by_reason": {"bad_enum": 1}, "copies_omitted_reason": None,
        "copies": [{"event_id": eid, "match_id": "m", "event_type": "x", "kind": "bad_team",
                    "field": None, "expected_reason": "bad_enum", "order": ORDER_BAD_FIRST,
                    "expected_dlq_key": f"id:{eid}", "kafka_partition": 0,
                    "kafka_offset": len(events)}]}
    with pytest.raises(ManifestError, match="also a v4 bad event"):
        parse_manifest(json.loads(json.dumps(raw)))


# --- R10c's bad-copy part (pure) ----------------------------------------------------------

def test_r10c_bad_copies() -> None:
    copies = [("id:a", "bad_enum", True), ("id:b", "out_of_range", True),
              ("id:c", "bad_enum", True), ("id:d", "bad_enum", False),
              ("id:e", "bad_enum", False)]
    actual = {"id:a": "bad_enum", "id:b": "bad_enum", "id:e": "bad_enum", "id:z": "x"}
    r = od.r10c_bad_copies(copies, actual)
    assert {k: r[k] for k in ("listed", "expect_row", "expect_none", "found", "missing",
                              "wrong_reason", "unexpected")} == {
        "listed": 5, "expect_row": 3, "expect_none": 2, "found": 1, "missing": 1,
        "wrong_reason": 1, "unexpected": 1}
    assert len(r["examples"]) == 3
    assert od.r10c_bad_copies([], actual)["listed"] == 0


def test_r10c_verdict_fails_on_a_row_a_valid_first_copy_must_not_have() -> None:
    ok = {"checkable": True, "expected": 2, "missing": 0, "wrong_reason": 0,
          "wrong_key_kind": 0, "examples": []}
    assert od.r10c_verdict(ok) == ("PASS", [])                     # v4 reports: no key
    assert od.r10c_verdict({**ok, "unexpected": 0}) == ("PASS", [])
    v, notes = od.r10c_verdict({**ok, "unexpected": 1, "examples": ["id:d ..."]})
    assert v == "FAIL" and "1 valid_first bad copies have a DLQ row" in notes[0]


def test_bad_copies_make_a_bad_data_run_for_r4_r5() -> None:
    from streaming import oracle as orc

    m = parse_manifest(json.loads(json.dumps(_v5())))
    out = orc.w_gate(m, [], {})
    assert out["checkable"] is False
    assert "bad-data run (manifest v5 bad_copies)" in out["reason"]


# --- verify: C6 is on (owner's decision 2026-12-20, D4.2) ------------------------------------

def test_verify_passes_c6_at_both_verdict_calls() -> None:
    """verify_manifest needs pyspark, so this reads its source: the constant is False and
    both `orc.verdicts` calls pass it (the Spark tests check the stored verdicts)."""
    tree = ast.parse(Path("streaming/verify_manifest.py").read_text(encoding="utf-8"))
    consts = [n for n in ast.walk(tree) if isinstance(n, ast.Assign)
              and any(getattr(t, "id", None) == "ISOLATION_DECIDES_UNDER_C" for t in n.targets)]
    assert len(consts) == 1 and ast.literal_eval(consts[0].value) is False
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call)
             and isinstance(n.func, ast.Attribute) and n.func.attr == "verdicts"
             and getattr(n.func.value, "id", None) == "orc"]
    assert len(calls) == 2
    for c in calls:
        kw = {k.arg: k.value for k in c.keywords}
        assert getattr(kw.get("isolation_decides_under_c"), "id", None) == (
            "ISOLATION_DECIDES_UNDER_C")
    import inspect

    from streaming import oracle as orc

    default = inspect.signature(orc.verdicts).parameters["isolation_decides_under_c"].default
    assert default is True                    # the rule before C6, kept for the comparison


# --- the orchestrator: R0 with copies, the SUMMARY ------------------------------------------

def test_r0_fails_when_the_runs_bronze_rows_differ_from_the_messages() -> None:
    base = {"result": "PASS", "duplicate_kafka_offsets": 0, "null_kafka_offset_rows": 0}
    assert rule_verdicts(base)["R0"] == "PASS"                          # v1-v4 reports
    assert rule_verdicts({**base, "run_rows": 17, "messages_delivered": 17})["R0"] == "PASS"
    assert rule_verdicts({**base, "run_rows": 16, "messages_delivered": 17})["R0"] == "FAIL"
    s = summarize_verify({**base, "run_rows": 17, "messages_delivered": 17,
                          "expected_copy_rows": 4})
    assert (s["run_rows"], s["messages_delivered"], s["expected_copy_rows"]) == (17, 17, 4)


def test_copies_summary() -> None:
    m = parse_manifest(json.loads(json.dumps(_v5())))
    s = copies_summary(m, "a_")
    assert s["a_messages"] == m.messages_delivered
    assert s["a_copies"] == {"dup": m.duplicates.copies_delivered,           # type: ignore[union-attr]
                             "bad_copy": m.bad_copies.copies_delivered}      # type: ignore[union-attr]
    assert s["a_shuffle"]["window_s"] == 5.0
    assert copies_summary(load_manifest(
        "tests/fixtures/manifests/v4_run_20261220T194059Z_seed1797795654724.json")) == {}


# --- smoke-mixed's config ------------------------------------------------------------------

def test_the_mixed_config_is_the_smoke_plus_copies_and_a_shuffle() -> None:
    mixed = load_config(MIXED, env={})
    smoke = load_config(MODES["smoke"]["config"], env={})
    assert MIXED == "simulator/config.mixed.yaml" and MODES["mixed"]["matches"] is None
    assert dataclasses.replace(mixed, dup_fraction=0.0, shuffle_window_s=0.0) == smoke
    assert (mixed.dup_fraction, mixed.shuffle_window_s, mixed.bad_copy_fraction) == (
        0.3, 5.0, 0.0)
    # Backfill and the smoke's span bound: labels hold by (b) in any send order (D3.11).
    assert (mixed.pace, mixed.late_fraction, mixed.bad_fraction) == (PACE_BACKFILL, 0.0, 0.0)
    assert max_timeline_span_ms(mixed) == 48_000 < mixed.assumed_watermark_s * 1000


def test_mixed_runs_are_about_12_events_and_4_copies() -> None:
    cfg = load_config(MIXED, env={})
    events, copies = [], []
    for seed in range(42, 82):
        _, plan = prepare_run(dataclasses.replace(cfg, seed=seed), now=NOW)
        events.append(sum(1 for p in plan if p.copy is None))
        copies.append(sum(1 for p in plan if p.copy == COPY_DUP))
        assert all(p.copy != COPY_BAD for p in plan)
    assert 11 <= sum(events) / len(events) <= 15
    assert 2.5 <= sum(copies) / len(copies) <= 5.5
