"""The chaos rounds' plan (e2e/chaos_plan.py): the seeds and the stops they draw are fixed."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from e2e import chaos_plan as plan
from simulator.config import load_config
from simulator.main import prepare_run

R, S, K, T = plan.RUNNING, plan.STARTUP, plan.KILL, plan.TERM

# Drawn once from Random(seed) and committed before any round (owner, 2026-12-21). A change
# here is a change of the experiment, not a refactoring.
PINNED: dict[int, tuple[int, list[tuple[str, float, str]]]] = {
    1: (20261221, [(S, 27.59, K), (S, 22.88, K), (R, 14.04, K), (R, 14.18, K), (R, 44.99, K),
                   (R, 56.14, K), (R, 15.89, K), (R, 39.47, K), (R, 31.3, K), (R, 13.05, K)]),
    2: (20261222, [(R, 5.46, K), (R, 12.9, K), (R, 31.2, K), (S, 6.93, K), (R, 23.05, K),
                   (R, 50.72, K), (R, 9.89, K), (S, 33.01, K), (R, 36.33, K), (R, 9.78, K)]),
    3: (20261223, [(R, 10.03, T), (R, 33.18, T), (R, 16.43, K), (R, 1.65, K), (R, 58.29, K),
                   (R, 2.73, K), (R, 17.99, T), (R, 2.36, K), (S, 33.98, T), (S, 37.92, T)]),
    4: (20261224, [(R, 6.87, K), (R, 23.56, K), (R, 59.11, K), (R, 29.62, K), (R, 30.98, K),
                   (R, 1.84, K), (R, 51.49, K), (R, 44.5, K), (R, 10.18, K), (R, 33.72, K)]),
}


@pytest.mark.parametrize("n", sorted(PINNED))
def test_every_round_draws_its_pinned_stops(n: int) -> None:
    seed, stops = PINNED[n]
    rnd = plan.ROUNDS[n]
    assert rnd.seed == seed
    drawn = plan.draw(rnd)
    assert [(s.when, s.delay_s, s.signal) for s in drawn] == stops
    assert [s.i for s in drawn] == list(range(1, 11))
    assert plan.draw(rnd) == drawn                       # no hidden state


def test_the_rounds_are_the_plans_rounds() -> None:
    for n, startup, term in ((1, 2, 0), (2, 2, 0), (3, 2, 5), (4, 0, 0)):
        stops = plan.draw(plan.ROUNDS[n])
        assert len(stops) == 10
        assert sum(s.when == S for s in stops) == startup
        assert sum(s.signal == T for s in stops) == term
        for s in stops:
            lo, hi = plan.STARTUP_DELAY_S if s.when == S else plan.RUNNING_DELAY_S
            assert lo <= s.delay_s <= hi


def test_no_two_runs_share_a_data_seed() -> None:
    seeds = [r.data_seed(k) for r in plan.ROUNDS.values() for k in range(1, 5)]
    assert len(set(seeds)) == len(seeds)


def test_round_2_sends_before_these_starts() -> None:
    stops = plan.draw(plan.ROUNDS[2])
    slots = plan.data_slots(stops)
    assert slots == plan.Slots(pair=5, smoke=(7, 9, 10))
    by_i = {s.i: s for s in stops}
    assert all(by_i[i].when == R for i in (slots.pair, *slots.smoke))
    assert min(slots.smoke) > slots.pair                 # nothing between the pair's phases


@pytest.mark.parametrize("n", sorted(plan.ROUNDS))
def test_any_schedule_gets_four_slots_in_order(n: int) -> None:
    slots = plan.data_slots(plan.draw(plan.ROUNDS[n]))
    assert slots.pair <= 5 and len(slots.smoke) == 3
    assert list(slots.smoke) == sorted(set(slots.smoke)) and slots.smoke[0] > slots.pair


def _send(n: int, **over: Any) -> tuple[int, float]:
    now = datetime(2026, 12, 21, 20, tzinfo=UTC)
    cfg = load_config(plan.CHAOS_CONFIG, env={},
                      overrides={"seed": plan.ROUNDS[n].data_seed(1), **over})
    _, sends = prepare_run(cfg, now=now)
    return len(sends), (sends[-1].send_at - now).total_seconds()


@pytest.mark.parametrize("n", [1, 3])
def test_the_realtime_runs_are_long_enough(n: int) -> None:
    cfg = load_config(plan.CHAOS_CONFIG, env={})
    assert (cfg.pace, cfg.dup_fraction, cfg.shuffle_window_s) == ("realtime", 0.05, 5.0)
    messages, seconds = _send(n)
    assert 230 <= messages <= 280 and 7 * 60 <= seconds <= 9 * 60


def test_round_4s_backfill_lasts_about_ten_minutes() -> None:
    messages, _ = _send(4, pace="backfill", time_scale=1.0, late_fraction=0.0, rate_per_s=0.4)
    assert 200 <= messages <= 280
    assert 8 * 60 <= messages / 0.4 <= 12 * 60


# --- where a stop landed ----------------------------------------------------------------

def silver(p: int | None, c: int | None, t: int | None = None) -> dict[str, Any]:
    return {"query_id": "q", "P": p, "C": c, "T": c if t is None else t, "txn_known": True}


def bronze(p: int, c: int) -> dict[str, Any]:
    return {"query_id": "b", "planned": p, "committed": c}


BOTH = ["bronze", "silver"]


def test_landed() -> None:
    assert plan.landed([], silver(7, 6), bronze(3, 2)) == [plan.STARTUP]
    assert plan.landed(["bronze"], silver(7, 7), bronze(3, 2)) == [plan.STARTUP]
    assert plan.landed(BOTH, silver(7, 7), bronze(3, 3)) == ["idle"]
    assert plan.landed(BOTH, silver(7, 6), bronze(3, 3)) == ["silver batch"]
    assert plan.landed(BOTH, silver(7, 7), bronze(3, 2)) == ["bronze batch"]
    assert plan.landed(BOTH, silver(7, 6), bronze(3, 2)) == ["silver batch", "bronze batch"]
    assert plan.landed(BOTH, silver(0, None), bronze(0, 0)) == ["silver batch"]


def test_last_write_names_the_last_completed_write() -> None:
    cut = {"dlq": 5, "late": 9, "silver": 20, "resolutions": None}
    now = dict(cut)
    assert plan.last_write(silver(7, 7), now, cut) is None          # nothing in flight
    assert plan.last_write(silver(7, 6), now, None) is None         # nothing to compare with
    assert plan.last_write(silver(7, 6), now, cut) == "none"
    for table, version, name in (("dlq", 6, "dlq"), ("late", 10, "late"),
                                 ("silver", 21, "silver"), ("resolutions", 0, "resolutions")):
        now[table] = version
        assert plan.last_write(silver(7, 6), now, cut) == name
    assert plan.last_write(silver(7, 6, t=7), now, cut) == "control"
    # A batch without late rows still ends after silver.
    assert plan.last_write(silver(7, 6), {**cut, "silver": 21}, cut) == "silver"


# --- the coverage rule ------------------------------------------------------------------

def stops_at(**counts: int) -> list[dict[str, Any]]:
    names = {"s": "silver batch", "b": "bronze batch", "u": plan.STARTUP, "i": "idle"}
    return [{"landed": [names[k]]} for k, n in counts.items() for _ in range(n)]


def test_coverage_rule_at_its_limits() -> None:
    assert plan.coverage(stops_at(s=5, b=3, u=4, i=18))["met"]
    for short in ({"s": 4, "b": 3, "u": 4}, {"s": 5, "b": 2, "u": 4}, {"s": 5, "b": 3, "u": 3}):
        c = plan.coverage(stops_at(**short))
        assert not c["met"] and len(c["missing"]) == 1


def test_a_stop_inside_both_batches_counts_for_both() -> None:
    c = plan.coverage([{"landed": ["silver batch", "bronze batch"]}] * 5 + stops_at(u=4))
    assert c["met"] and c["stops"] == 9 and c["counts"]["bronze batch"] == 5
