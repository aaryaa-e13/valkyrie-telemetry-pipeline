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


def test_new_files_lists_only_the_reports_this_run_wrote(tmp_path) -> None:
    d = tmp_path / "verify"
    assert sm.new_files(d, set()) == []                       # no folder yet
    d.mkdir()
    (d / "verify-a-1.json").write_text("{}")
    before = set(sm.new_files(d, set()))
    (d / "verify-a-2.json").write_text("{}")
    (d / "notes.txt").write_text("x")
    assert sm.new_files(d, before) == [str(d / "verify-a-2.json")]


def test_save_output_writes_the_whole_text_only_when_asked(tmp_path) -> None:
    """Phase 4 slice 5b: S5b.5's sampled verify keeps verify's whole JSON report."""
    text = "\n".join(f"line {i}" for i in range(100)) + "\n"
    sm.save_output(None, text)                                   # no file asked: nothing
    assert list(tmp_path.iterdir()) == []
    sm.save_output(tmp_path / "sub" / "verify.out", text)
    assert (tmp_path / "sub" / "verify.out").read_text(encoding="utf-8") == text
