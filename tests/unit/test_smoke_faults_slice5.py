"""Slice 5 (D3.10): the pure helpers of e2e/smoke_faults.py (no docker, no Kafka)."""

from __future__ import annotations

import argparse
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from e2e import smoke_faults as smf
from e2e.orchestrator import Abort


def test_point_specs() -> None:
    assert smf.parse_points("all") == list(smf.D26_POINTS)            # D2.6 meaning kept
    batch = smf.parse_points("phase3-batch")
    assert batch == list(smf.BATCH_ORDER) and len(batch) == 10
    # each gold point comes right after a replay point (it needs that replay's new cut)
    for i, p in enumerate(batch):
        if p.startswith("gold_"):
            assert batch[i - 1].startswith("replay_")
    assert smf.parse_points("after_dlq, replay_after_start") == ["after_dlq",
                                                                 "replay_after_start"]
    with pytest.raises(argparse.ArgumentTypeError):
        smf.parse_points("after_dlq,nope")
    with pytest.raises(argparse.ArgumentTypeError):
        smf.parse_points(" , ")


def _manifest(entries: dict[str, Any] | None) -> Any:
    bad = None if entries is None else SimpleNamespace(bad_events=entries)
    return SimpleNamespace(bad_data=bad, path=Path("m.json"))


def _entry(cls: str, code: str, kk: str | None, part: int = 0, off: int = 0) -> Any:
    return SimpleNamespace(expected_class=cls, expected_code=code, expected_key_kind=kk,
                           kafka_partition=part, kafka_offset=off, kind="k")


def test_expected_dlq_keys_keyed_by_id_and_keyless_by_offset() -> None:
    m = _manifest({"e1": _entry("dlq", "unknown_event_type", "id"),
                   "e2": _entry("dlq", "not_json", "offset", 3, 41)})
    assert smf.expected_dlq(m) == {("id", "e1"): "unknown_event_type",
                                   ("off", (3, 41)): "not_json"}
    with pytest.raises(Abort):
        smf.expected_dlq(_manifest(None))
    with pytest.raises(Abort):                         # E must be DLQ-only
        smf.expected_dlq(_manifest({"e3": _entry("flag", "self_kill", None)}))


def test_judge_e_needs_every_phase3_rule_pass() -> None:
    ok = {"result": "PASS", "silver": {"dlq": {"verdicts": {r: "PASS" for r in smf.sb.RULES}}}}
    assert smf.judge_e(ok) == []
    nc = {**ok, "silver": {"dlq": {"verdicts": {**{r: "PASS" for r in smf.sb.RULES},
                                                "R11": "NOT CHECKABLE"}}}}
    assert smf.judge_e(nc) == ["R11 NOT CHECKABLE"]
    assert smf.judge_e({**ok, "result": "FAIL"}) != []


def test_orphan_problems_only_for_files_with_rows() -> None:
    d = {"late": {"rows": 3, "orphan_files_empty": 1, "orphan_files_with_rows": 0},
         "dlq": {"rows": 0, "orphan_files_empty": 0, "orphan_files_with_rows": 2}}
    assert smf.orphan_problems(d) == ["dlq: 2 new orphan files with rows"]


def test_orphan_problems_count_an_unreadable_orphan_as_one_that_may_hold_rows() -> None:
    """D4.7: an orphan whose footer does not read is never taken as empty."""
    d = {"control": {"rows": 1, "orphan_files_empty": 3, "orphan_files_with_rows": 0,
                     "orphan_files_unreadable": 2},
         "late": {"rows": 2, "orphan_files_empty": 1, "orphan_files_with_rows": 0}}
    assert smf.orphan_problems(d) == [
        "control: 2 new unreadable orphan files (they may have held rows)"]


def test_the_faults_file_is_used_only_through_named_runs_in_launch() -> None:
    """launch_and_kill runs the faults file with a fixed --name and without --rm (so the
    container can be inspected after the SIGKILL)."""
    import inspect

    src = inspect.getsource(smf.launch_and_kill)
    assert '"run", "--name", name, "-T"' in src and '"--rm"' not in src
    assert "FAULTS_FILE" in src


def _line(msg: str, **f: Any) -> str:
    import json

    return json.dumps({"msg": msg, **f})


def test_a_start_is_done_only_when_both_queries_started() -> None:
    """Slice 5 run 1: a stop right after the silver guard line exited 143 (the SIGTERM
    handler is installed after both queries start)."""
    guard = _line("start-up state", logger="streaming.silver", mode="resume")
    logs = [guard]
    st = smf.startup_state(logs)
    assert st["mode"] == "resume" and not st["done"]
    logs.append(_line("tables ready"))
    assert not smf.startup_state(logs)["done"]
    logs.append(_line("query started", name="bronze"))
    assert not smf.startup_state(logs)["done"]
    logs.append(_line("query started", name="silver"))
    st = smf.startup_state(logs)
    assert st["done"] and st["queries_started"] == ["bronze", "silver"] and not st["refused"]


def test_a_refused_start_is_reported() -> None:
    st = smf.startup_state([_line("start-up refused", error="writer lease held")])
    assert st["refused"] and not st["done"] and st["mode"] is None
