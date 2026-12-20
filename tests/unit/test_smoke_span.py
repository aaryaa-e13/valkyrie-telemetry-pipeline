"""Slice 6a decision S1 A (DECISIONS D3.11): the plain smoke's timeline is shorter than W.
Phase 4 slice 3: smoke-faults' wait for run C uses the tiny config's bound.

R4/R5 trust the manifest's band labels: an event labelled on time must end in silver. In a
backfill run that holds only while the run's span (newest minus oldest event_time) is below
the watermark W. Then the run's own rows can never lift the watermark past one of its own
events, however Kafka splits the run into silver batches (after smoke 4 of the slice 6a
after sequence: 2 batches, tiny config, R4/R5 FAIL with nothing lost; WHAT_BROKE).
"""

from __future__ import annotations

import dataclasses
from datetime import UTC, datetime

from e2e.orchestrator import MODES
from simulator.config import PACE_BACKFILL, load_config
from simulator.generator import generate_events, max_timeline_span_ms

SMOKE = MODES["smoke"]["config"]
TINY = "simulator/config.tiny.yaml"
START = datetime(2026, 1, 1, tzinfo=UTC)
SEEDS = range(300)


def _spans_ms(path: str) -> list[int]:
    cfg = load_config(path, env={})
    out = []
    for seed in SEEDS:
        events = generate_events(dataclasses.replace(cfg, seed=seed), START)
        times = [e.event_time for e in events]
        out.append(int((max(times) - min(times)).total_seconds() * 1000))
    return out


def test_the_smoke_mode_sends_the_short_config() -> None:
    assert SMOKE == "simulator/config.smoke.yaml"


def test_the_smoke_span_bound_is_below_w_by_construction() -> None:
    cfg = load_config(SMOKE, env={})
    # Good data, no deliberate lateness, uncompressed backfill: every event is labelled
    # on time, so R4/R5 are judged on it whenever the run is isolated.
    assert (cfg.pace, cfg.time_scale, cfg.late_fraction, cfg.bad_fraction) == (
        PACE_BACKFILL, 1.0, 0.0, 0.0)
    assert max_timeline_span_ms(cfg) == 48_000          # 5 + 5 + 2 x 4 + 30 s
    assert max_timeline_span_ms(cfg) < cfg.assumed_watermark_s * 1000


def test_the_bound_holds_on_generated_runs() -> None:
    for path in (SMOKE, TINY, "simulator/config.bad.yaml", "simulator/config.yaml"):
        bound = max_timeline_span_ms(load_config(path, env={}))
        spans = _spans_ms(path)
        assert max(spans) <= bound, (path, max(spans), bound)


def test_smoke_runs_stay_under_w_and_tiny_runs_never_do() -> None:
    w_ms = load_config(SMOKE, env={}).assumed_watermark_s * 1000
    assert max(_spans_ms(SMOKE)) < w_ms
    # Why the tiny config could not stay: its bound is 138 s, and every tiny run spans at
    # least one 60 s match plus 2 picks of >= 1 s. smoke-faults keeps it on purpose: its run
    # C is then never isolated (A' is sent after it), so R4/R5 are never judged there.
    assert max_timeline_span_ms(load_config(TINY, env={})) == 138_000
    assert min(_spans_ms(TINY)) >= 62_000 > w_ms


def test_smoke_faults_waits_for_the_tiny_bound() -> None:
    """Phase 4 slice 3: smoke-faults sends C after A's end + MAX_TIMELINE_S - W + C_MARGIN_S.

    A's events start no later than its end (t_a_end), so A, and A' (A again, sent after
    C, whose Kafka times no longer clamp its events), lift the watermark to at most
    t_a_end + span - W. C's events start at its send time, so C is on time by at least
    MAX_TIMELINE_S - span + C_MARGIN_S: C_MARGIN_S for the longest tiny run, the bound."""
    from e2e import smoke_faults as sf

    bound_ms = max_timeline_span_ms(load_config(TINY, env={}))
    assert sf.MAX_TIMELINE_S * 1000 == bound_ms == 138_000
    send_c_s = sf.MAX_TIMELINE_S - sf.W_S + sf.C_MARGIN_S        # after t_a_end
    for span_s in (bound_ms / 1000, max(_spans_ms(TINY)) / 1000):
        assert send_c_s - (span_s - sf.W_S) >= sf.C_MARGIN_S, span_s
    # the old 125 s did not cover every tiny run: some generated runs are longer
    assert max(_spans_ms(TINY)) > 125_000
