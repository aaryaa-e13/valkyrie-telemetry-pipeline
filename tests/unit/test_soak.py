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


@pytest.mark.parametrize(("samples", "want"), [
    ([(0, 0), (15, 0), (30, 20), (45, 0)], 35.0),        # the old 0 at 15 is no recovery
    ([(0, 0), (15, None), (30, 0)], 20.0),               # no number counts as waiting
    ([(0, 5), (15, 20), (30, 35)], None), ([(0, 0), (15, 0)], None)])
def test_recovery(samples, want):
    assert soak.recovery(samples, 10) == want


def test_the_targets_are_those_of_the_plan():
    """No number of an SLO changes after it was measured."""
    assert soak.TARGETS == {"fresh_share": 0.99, "recovered_within_s": 180.0,
                            "recovered_share": 0.95, "refused_rows": 0,
                            "job_memory_bytes": 2.8 * 1024**3, "released_within_s": 1800.0}
