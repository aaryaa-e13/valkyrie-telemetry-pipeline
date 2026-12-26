"""How the two hours are judged (Phase 8, slice 8.5)."""

from __future__ import annotations

from typing import Any

import pytest

from e2e import soak

GOOD: dict[str, Any] = {"fresh_share": 0.9951, "recovered_after_s": [80.0, 95.0, 179.0],
                        "refused_rows": 0, "job_memory_peak": 2.7 * soak.GIB,
                        "unreleased_peak_s": 60.0}


def test_kills_are_seeded_and_apart():
    for seed in range(50):
        found = soak.kill_minutes(seed)
        assert found == soak.kill_minutes(seed) and len(found) == 3
        assert found[0] >= 15 and found[-1] <= 105
        assert min(b - a for a, b in zip(found, found[1:], strict=False)) >= 20


@pytest.mark.parametrize(("change", "missed"), [
    ({}, []), ({"fresh_share": 0.9899}, ["Fresh"]),
    ({"recovered_after_s": [80.0, 95.0, 181.0]}, ["Recovers"]),
    ({"recovered_after_s": [80.0, 95.0, None]}, ["Recovers"]), ({"refused_rows": 1}, ["Clean"]),
    ({"job_memory_peak": 2.81 * soak.GIB}, ["Within memory"]),
    ({"unreleased_peak_s": 1801.0}, ["Released"])])
def test_each_promise_can_be_missed(change, missed):
    got = soak.judge(GOOD | change)
    assert [k for k, r in got.items() if r["result"] == "MISSED"] == missed
    assert all(r["result"] in ("met", "MISSED") for r in got.values())


def test_no_number_is_neither_met_nor_missed():
    got = soak.judge(GOOD | {"fresh_share": None, "unreleased_peak_s": None})
    assert {k for k, r in got.items() if r["result"] == "NOT MEASURED"} == {"Fresh", "Released"}


@pytest.mark.parametrize(("samples", "finished", "want"), [
    # The old 5 at 15 is no recovery: silver has ended no batch since the restart at 10.
    ([(0, 5), (15, 5), (30, 40), (45, 30)], {0: 0, 15: 0, 30: 28, 45: 41}, 35.0),
    ([(0, 5), (15, None), (30, 12)], {30: 28}, 20.0),              # no number is no answer
    ([(0, 5), (15, 31), (30, 31)], {15: 14, 30: 28}, None),        # 31 s are over the line
    ([(0, 5), (15, 5)], {0: 0, 15: 0}, None)])
def test_recovery(samples, finished, want):
    assert soak.recovery(samples, finished, 10, 30) == want


def test_how_often_calm_moments_miss_the_question():
    """A kill at 1500. The moments from 1320 to 2100 are its own and do not count."""
    looks = [(15.0 * i, 10.0) for i in range(201)]                       # until 3000
    finished = {t: t + 1 for t, _ in looks}
    assert soak.calm_misses(looks, finished, [1500.0], 30) == {
        "moments": 88 + 48, "missed": 0, "share": 0.0}
    waits = [(t, 40.0 if 300 <= t <= 600 else w) for t, w in looks]      # 300 s behind, no kill
    got = soak.calm_misses(waits, finished, [1500.0], 30)
    assert got["missed"] == len([t for t, _ in looks if 300 <= t < 615 - 180])
    assert soak.calm_misses(looks[:3], finished, [], 30)["share"] is None


def test_the_targets_are_those_of_the_plan():
    """No number of an SLO changes after it was measured. `recovered_waiting_s` is a new question
    for the next run, set before that run (2026-12-25)."""
    assert soak.TARGETS == {"fresh_share": 0.99, "recovered_within_s": 180.0,
                            "recovered_share": 0.95, "recovered_waiting_s": 30.0,
                            "refused_rows": 0,
                            "job_memory_bytes": 2.8 * 1024**3, "released_within_s": 1800.0}
