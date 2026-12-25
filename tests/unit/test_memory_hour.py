"""How the memory hours are summed up (Phase 5, slice 5.0b). No Docker."""

from __future__ import annotations

import json

import pytest

from bench import memory_hour as mh


def test_the_highest_value_counts_from_the_start_and_the_shares_only_steady_work():
    looks = [(0.0, int(2.9 * mh.GIB)), (300.0, int(2.0 * mh.GIB)), (315.0, int(2.65 * mh.GIB)),
             (330.0, int(2.75 * mh.GIB)), (345.0, int(2.5 * mh.GIB))]
    got = mh.summary(looks, 300.0)
    assert (got["highest_gib"], got["highest_after_min"], got["looks"]) == (2.9, 0.0, 5)
    assert got["steady_median_gib"] == 2.575
    assert got["steady_share_over"] == {"2.6": 0.5, "2.7": 0.25, "2.8": 0.0}


def test_batches_are_read_from_the_jobs_log_after_the_warm_up():
    def line(ts: str, query: str, ms: int, msg: str = "batch progress") -> str:
        return json.dumps({"ts": ts, "msg": msg, "query": query, "trigger_ms": ms})
    log = ["no json", line("10:00", "silver", 99_000), line("10:05", "silver", 10_000),
           line("10:06", "silver", 12_000), line("10:06", "bronze", 2_000, "query started")]
    assert mh.batches(log, "10:05") == {
        "bronze": None, "silver": {"n": 2, "median": 11.0, "p90": 12.0, "max": 12.0}}


def test_a_job_is_named_with_its_copy_and_its_settings():
    assert mh.job("a:today:") == ("a", "today", {})
    assert mh.job("b:heap:SPARK_DRIVER_MEMORY=1280m,X=1") == (
        "b", "heap", {"SPARK_DRIVER_MEMORY": "1280m", "X": "1"})
    with pytest.raises(ValueError):
        mh.job("b")
