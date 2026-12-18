"""Unit tests for e2e.silver_checks (log parsing, MERGE timing, pruning evidence)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from common.delta_log import DeltaLogError, read_commits
from common.spark_rest import MergeScan
from e2e import silver_checks


def _rec(batch: int, merge_ms: int, skipped: bool = False, inserted: int = 1) -> str:
    return json.dumps({"msg": "silver batch", "batch_id": batch, "rows_in": 5,
                       "merge_skipped": skipped, "merge_ms": merge_ms,
                       "inserted_this_attempt": inserted,
                       "merge_lo": None if skipped else "2026-11-09",
                       "merge_hi": None if skipped else "2026-11-10"})


def test_records_and_timing() -> None:
    lines = ["not json", _rec(0, 900), '{"msg": "batch progress", "batch_id": 0}',
             _rec(1, 0, skipped=True), _rec(2, 12_000)]
    recs = silver_checks.silver_batch_records(lines)
    assert [r["batch_id"] for r in recs] == [0, 1, 2]
    t = silver_checks.merge_timing(recs, 10.0)
    assert (t["batches"], t["batches_with_merge"], t["max_merge_ms"], t["over_trigger"]) == (
        3, 2, 12_000, 1)
    assert silver_checks.merge_timing([], 10.0)["max_merge_ms"] is None


def _commit(table: Path, v: int, actions: list[dict]) -> None:
    log = table / "_delta_log"
    log.mkdir(parents=True, exist_ok=True)
    (log / f"{v:020d}.json").write_text("\n".join(json.dumps(a) for a in actions))


def test_scan_evidence_uses_version_before_the_merge(tmp_path: Path,
                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    t = tmp_path / "silver"
    add = lambda p, d: {"add": {"path": p, "partitionValues": {"event_date": d}}}  # noqa: E731
    _commit(t, 0, [{"metaData": {"id": "s"}}])
    _commit(t, 1, [{"commitInfo": {"operation": "MERGE"}}, add("a", "2026-11-01"),
                   add("b", "2026-11-09")])
    _commit(t, 2, [{"commitInfo": {"operation": "MERGE"}}, add("c", "2026-11-10")])
    monkeypatch.setattr(silver_checks.spark_rest, "newest_merge_scan",
                        lambda ui: MergeScan(7, "MERGE", 1, 1))
    ev = silver_checks.merge_scan_evidence("http://ui", t, silver_checks.silver_batch_records(
        [_rec(4, 300)]))
    assert ev["measured"] and (ev["files_in_window"], ev["live_files"]) == (1, 2)
    assert ev["matches_log"] is True
    none = silver_checks.merge_scan_evidence("http://ui", t, [])
    assert none["measured"] is False


def _evidence_after_scan(t: Path, monkeypatch: pytest.MonkeyPatch) -> dict:
    """merge_scan_evidence with a MERGE batch and a scan in the UI, so it reaches the log."""
    monkeypatch.setattr(silver_checks.spark_rest, "newest_merge_scan",
                        lambda ui: MergeScan(7, "MERGE", 1, 1))
    return silver_checks.merge_scan_evidence("http://ui", t, silver_checks.silver_batch_records(
        [_rec(4, 300)]))


def _merge(d: str) -> list[dict]:
    return [{"commitInfo": {"operation": "MERGE"}},
            {"add": {"path": d, "partitionValues": {"event_date": d}}}]


def test_scan_evidence_without_commit_zero_is_not_measured(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    t = tmp_path / "silver"
    _commit(t, 1, _merge("2026-11-09"))   # commit 0 removed, as Delta's log cleanup does
    _commit(t, 2, _merge("2026-11-10"))
    with pytest.raises(DeltaLogError) as refused:
        read_commits(t)
    ev = _evidence_after_scan(t, monkeypatch)
    assert ev == {"measured": False, "reason": str(refused.value)}
    assert "JSON commit 0 is missing (the oldest JSON commit left is version 1)" in ev["reason"]


def test_scan_evidence_with_a_skipped_version_is_not_measured(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    t = tmp_path / "silver"
    _commit(t, 0, [{"metaData": {"id": "s"}}])
    _commit(t, 2, _merge("2026-11-09"))   # versions 1 and 3 have no commit file
    _commit(t, 4, _merge("2026-11-10"))
    with pytest.raises(DeltaLogError) as refused:
        read_commits(t)
    ev = _evidence_after_scan(t, monkeypatch)
    assert ev == {"measured": False, "reason": str(refused.value)}
    assert "2 version(s) skipped between 0 and 4: no JSON commit for 1, 3" in ev["reason"]


@pytest.mark.parametrize("error", [ValueError("not a DeltaLogError"),
                                   FileNotFoundError("no _delta_log")],
                         ids=["plain-ValueError", "FileNotFoundError"])
def test_scan_evidence_other_read_commits_errors_still_raise(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error: Exception) -> None:
    def fail(table: Path) -> None:
        raise error

    monkeypatch.setattr(silver_checks, "read_commits", fail)
    with pytest.raises(type(error)) as raised:
        _evidence_after_scan(tmp_path / "silver", monkeypatch)
    assert raised.value is error


def test_late_summary_sums_attempts_and_reports_snapshot_batches() -> None:
    from e2e.silver_checks import late_summary

    recs = [
        {"batch_id": 0, "in_initial_snapshot": True, "late_rows": 0, "wm_read_ms": 0},
        {"batch_id": 1, "in_initial_snapshot": False, "late_rows": 3, "late_dup_of_silver": 3,
         "late_inserted_this_attempt": 0, "dup_of_late": 0, "clamped_rows": 1,
         "watermark_used": "2026-11-19T12:00:00", "wm_read_ms": 40, "late_ms": 900},
        {"batch_id": 2, "in_initial_snapshot": False, "late_rows": 0, "dup_of_late": 2,
         "watermark_used": "2026-11-19T12:01:00", "wm_read_ms": 60},
    ]
    s = late_summary(recs)
    assert (s["batches"], s["snapshot_batches"], s["batches_with_late_rows"]) == (3, 1, 1)
    assert (s["late_rows"], s["late_dup_of_silver"], s["late_inserted"], s["dup_of_late"],
            s["clamped_rows"]) == (3, 3, 0, 2, 1)
    assert s["watermarks"] == ["2026-11-19T12:00:00", "2026-11-19T12:01:00"]
    assert (s["median_wm_read_ms"], s["median_late_ms"]) == (40, 900)
    assert late_summary([])["median_wm_read_ms"] is None


def test_union_line_has_the_c7_numbers() -> None:
    from e2e.orchestrator import union_line

    sv = {"silver_found_ids": 11, "late_found_ids": 2, "in_both_ids": 0, "consistency": {
        "checkable": True, "silver_rows_upto_batch": 500, "late_rows_upto_batch": 7,
        "bronze_keyed_distinct_ids": 507, "bronze_keyless_rows": 3, "control_excluded_total": 3}}
    line = union_line(sv)
    assert "|S| 11, |L| 2, S ∩ L 0" in line
    assert "silver 500 + late 7 vs bronze distinct keyed ids 507; keyless 3" in line
    assert "not checkable (x)" in union_line({"consistency": {"checkable": False,
                                                              "reason": "x"}})
