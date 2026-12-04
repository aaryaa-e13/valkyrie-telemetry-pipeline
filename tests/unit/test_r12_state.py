"""common/r12_state.py and e2e.orchestrator.record_r12_state (slice 3 part 2, option b)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from common import r12_state
from e2e import orchestrator

CUT = {"silver": 211, "late": 55, "dlq": 6, "resolutions": 3}


def _report(verdict: str = "PASS", mode: str = "default",
            cand: dict[str, Any] | None = None) -> dict[str, Any]:
    c = cand if cand is not None else {"replay_id": "rp-3", "cut": dict(CUT)}
    return {"silver": {"dlq": {"verdicts": {"R12": verdict},
                               "r12": {"scope": {"mode": mode}, "state_candidate": c}}}}


def test_read_a_missing_file_is_no_state(tmp_path: Path) -> None:
    st, note = r12_state.read(tmp_path / "none.json")
    assert st is None and "no state file" in str(note)


@pytest.mark.parametrize("text", ["{not json", json.dumps({"version": 2}),
                                  json.dumps({"version": 1, "replay_id": "x",
                                              "cut": {"silver": 1}})])
def test_read_refuses_a_bad_file(tmp_path: Path, text: str) -> None:
    p = tmp_path / "s.json"
    p.write_text(text, encoding="utf-8")
    st, note = r12_state.read(p)
    assert st is None and note


def test_candidate_only_for_pass_in_default_or_all() -> None:
    assert r12_state.candidate(_report())["replay_id"] == "rp-3"
    assert r12_state.candidate(_report(mode="all"))["scope"] == "all"
    assert r12_state.candidate(_report(verdict="FAIL")) is None
    assert r12_state.candidate(_report(verdict="not checkable: x")) is None
    assert r12_state.candidate(_report(mode="replay-id")) is None
    assert r12_state.candidate({"result": "PASS"}) is None


def test_write_then_read_round_trip_and_unchanged_keeps_the_first_record(
        tmp_path: Path) -> None:
    p = tmp_path / "status" / "r12.json"
    t = datetime(2026, 12, 4, 16, 0, tzinfo=UTC)
    st = r12_state.write(p, r12_state.candidate(_report()), "manifests/a.json", now=t)
    assert r12_state.read(p) == (st, None)
    assert st["recorded_at"] == "2026-12-04T16:00:00Z"
    again = r12_state.record(_report(), "manifests/b.json", p)
    assert again is not None and again["manifest"] == "manifests/a.json"
    newer = _report(cand={"replay_id": "rp-4", "cut": {**CUT, "silver": 213}})
    assert r12_state.record(newer, "manifests/c.json", p)["replay_id"] == "rp-4"
    assert list(p.parent.iterdir()) == [p]               # no temp file left behind


def test_record_writes_nothing_for_a_failed_r12(tmp_path: Path) -> None:
    p = tmp_path / "r12.json"
    assert r12_state.record(_report(verdict="FAIL"), "m", p) is None
    assert not p.exists()


def test_orchestrator_records_and_survives_an_unwritable_path(tmp_path: Path) -> None:
    p = tmp_path / "r12.json"
    assert orchestrator.record_r12_state(_report(), "m.json", str(p))["replay_id"] == "rp-3"
    blocker = tmp_path / "file"
    blocker.write_text("x", encoding="utf-8")
    assert orchestrator.record_r12_state(_report(), "m.json", str(blocker / "r12.json")) \
        is None
