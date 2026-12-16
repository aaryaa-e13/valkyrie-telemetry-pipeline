"""bench/smoke_measure.py slice 6 fields: the job's step timers and files_read (D3.11)."""

from __future__ import annotations

import json

from bench import smoke_measure as sm


def _batch(bid: int, rows: int, **ms: int) -> str:
    return json.dumps({"msg": "silver batch", "batch_id": bid, "rows_in": rows, **ms})


def test_step_timers_take_batches_with_rows_and_skip_the_first_after_a_start() -> None:
    lines = ["noise", _batch(0, 5, wm_read_ms=900, merge_ms=9000),
             _batch(1, 0, wm_read_ms=1, merge_ms=1),
             _batch(2, 4, wm_read_ms=100, merge_ms=1000, cut_ms=50),
             _batch(3, 4, wm_read_ms=300, merge_ms=3000, cut_ms=70)]
    out = sm.step_timers(lines, skip_first=True)
    assert out["batches"] == 2
    assert out["wm_read_ms"] == {"ms": [100, 300], "median": 200}
    assert out["merge_ms"]["median"] == 2000 and out["cut_ms"]["ms"] == [50, 70]
    assert out["dlq_ms"] == {"ms": [], "median": None}
    assert sm.step_timers(lines, skip_first=False)["wm_read_ms"]["ms"] == [900, 100, 300]


def test_files_read_comes_from_a_measured_merge_scan_only() -> None:
    doc = {"silver_evidence": {"merge_scan": {"measured": True, "files_read": 7}}}
    assert sm.files_read("SUMMARY " + json.dumps(doc)) == 7
    doc["silver_evidence"]["merge_scan"]["measured"] = False
    assert sm.files_read("SUMMARY " + json.dumps(doc)) is None
    assert sm.files_read(None) is None and sm.files_read("SUMMARY {bad") is None
