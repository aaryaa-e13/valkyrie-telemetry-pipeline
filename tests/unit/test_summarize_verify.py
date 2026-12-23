"""The smoke SUMMARY line carries the R4-R6 verdicts and both gates (slice 5)."""

from __future__ import annotations

import json

from e2e.orchestrator import summarize_verify


def test_oracle_verdicts_and_gates_in_the_summary() -> None:
    v = {"R4": "not checkable: isolation: not isolated: ...", "R6a": "PASS"}
    rep = {"silver": {"oracle": {"verdicts": v, "w_check": {"reason": None, "w_s": 60},
                                 "isolation": {"reason": "not isolated: ...",
                                               "margin_ms": -5}}}}
    assert summarize_verify(rep)["silver"]["oracle"] == {
        "verdicts": v, "w_check": 60, "labels": None, "labels_numbers": None,
        "isolation_margin_ms": -5, "isolation": "not isolated: ..."}
    assert summarize_verify({})["silver"]["oracle"] == {
        "verdicts": None, "w_check": None, "labels": None, "labels_numbers": None,
        "isolation_margin_ms": None, "isolation": None}


def test_the_summary_says_how_the_labels_held_or_why_not() -> None:
    """Phase 4 slice 2 (D4.2): the condition, or the reason, and the numbers behind it."""
    lab = {"condition": "c", "conditions_met": ["c"], "reason": None,
           "a": {"silver_batches": 3}, "b": {"margin_ms": -20_000},
           "c": {"max_wait_ms": 4_100, "clock_problems": 0}}
    o = {"verdicts": {}, "w_check": {"w_s": 60}, "labels": lab, "isolation": {}}
    got = summarize_verify({"silver": {"oracle": o}})["silver"]["oracle"]
    assert (got["labels"], got["labels_numbers"]) == ("(c)", {
        "silver_batches": 3, "own_margin_ms": -20_000, "max_keep_wait_ms": 4_100,
        "clock_problems": 0})
    why = "labels may not hold ((a) 2 silver batches; ...)"
    o["labels"] = {**lab, "condition": None, "conditions_met": [], "reason": why}
    assert summarize_verify({"silver": {"oracle": o}})["silver"]["oracle"]["labels"] == why


def test_the_summary_records_r12_scope() -> None:
    """Slice 3 part 3: every smoke SUMMARY shows which replays got R12b, g, h."""
    r12 = {"checkable": True, "replays": 3, "heavy_checked": [], "seconds": {"total": 4.0},
           "scope": {"mode": "default", "in_scope": [], "skipped": ["rp-1", "rp-2"],
                     "note": "replays newer than rp-2", "error": None},
           "R12a": {"violations": 0, "examples": []}}
    out = summarize_verify({"silver": {"dlq": {"r12": r12}}})["silver"]["dlq"]["r12"]
    assert out == {"checkable": True, "replays": 3, "heavy_checked": [],
                   "seconds": {"total": 4.0},
                   "scope": {"mode": "default", "in_scope": [], "skipped": ["rp-1", "rp-2"],
                             "note": "replays newer than rp-2"}}
    assert summarize_verify({})["silver"]["dlq"]["r12"]["scope"]["mode"] is None


def test_rule_verdicts_copies_every_rule_and_the_r12_r13_parts() -> None:
    from e2e.orchestrator import R12_PARTS, R13_PARTS, rule_verdicts

    r12 = {"checkable": True, "unreadable_cuts": [{"replay_id": "rp-3", "error": "x"}],
           **{p: {"violations": 0, "examples": []} for p in R12_PARTS}}
    r12["R12f"] = {"violations": 2, "examples": ["k"]}
    r13 = {"checkable": True, **{p: {"violations": 0, "examples": []} for p in R13_PARTS}}
    rep = {"result": "FAIL", "duplicate_kafka_offsets": 0, "null_kafka_offset_rows": 0,
           "silver": {"result": "FAIL",
                      "oracle": {"verdicts": {"R4": "PASS", "R6a": "PASS"}},
                      "dlq": {"verdicts": {"R8": "PASS", "R12": "FAIL", "R14": "PASS"},
                              "r12": r12}},
           "gold": {"verdicts": {"R13": "PASS"}, "r13": r13}}
    out = rule_verdicts(rep)
    assert {k: out[k] for k in ("result", "R0", "silver", "R4", "R6a", "R8", "R12", "R13",
                                "R14")} == {
        "result": "FAIL", "R0": "PASS", "silver": "FAIL", "R4": "PASS", "R6a": "PASS",
        "R8": "PASS", "R12": "FAIL", "R13": "PASS", "R14": "PASS"}
    assert out["R12_parts"]["R12f"] == 2 and sum(out["R12_parts"].values()) == 2
    assert out["R12_unreadable_cuts"] == ["rp-3"]
    assert out["R13_parts"] == {p: 0 for p in R13_PARTS}
    assert summarize_verify(rep)["rules"] == out


def test_rule_verdicts_of_an_empty_report_is_all_unknown() -> None:
    from e2e.orchestrator import rule_verdicts

    out = rule_verdicts({})
    assert (out["R0"], out["R12_parts"], out["R13_parts"], out["R12_unreadable_cuts"]) == (
        None, None, None, [])
    assert {k for k, v in out.items() if v not in (None, [])} == set()


def _failing_report() -> dict:
    """The shape of after smoke 4's report (slice 6a): R4/R5 FAIL, everything else PASS."""
    return {"result": "FAIL", "notes": ["silver: R4: 3 late ids ...", "silver: R5: ..."],
            "duplicate_kafka_offsets": 0, "null_kafka_offset_rows": 0,
            "silver": {"result": "FAIL",
                       "oracle": {"verdicts": {"R4": "FAIL", "R5": "FAIL", "R6a": "PASS"}},
                       "dlq": {"verdicts": {"R8": "PASS", "R14": "PASS"}}}}


def test_a_failing_verify_still_saves_every_rule_in_the_summary(monkeypatch) -> None:
    """Slice 6a S2: verify() fills the SUMMARY before it raises, so a FAIL keeps the
    per-rule verdicts (after smoke 4's SUMMARY had none)."""
    import pytest

    import e2e.orchestrator as orch

    monkeypatch.setattr(orch, "verify_report", lambda *a, **k: (1, _failing_report()))
    monkeypatch.setattr(orch, "say", lambda *a, **k: None)
    summary: dict = {}
    with pytest.raises(orch.Abort) as exc:
        orch.verify(object(), verbose=False, summary=summary)  # type: ignore[arg-type]
    assert exc.value.code == orch.EXIT_VERIFY
    rules = summary["verify"]["rules"]
    assert (rules["result"], rules["R0"], rules["silver"]) == ("FAIL", "PASS", "FAIL")
    assert (rules["R4"], rules["R5"], rules["R6a"], rules["R8"], rules["R14"]) == (
        "FAIL", "FAIL", "PASS", "PASS", "PASS")


def test_a_passing_verify_saves_the_same_summary(monkeypatch) -> None:
    import e2e.orchestrator as orch

    rep = _failing_report()
    rep["result"] = rep["silver"]["result"] = "PASS"
    monkeypatch.setattr(orch, "verify_report", lambda *a, **k: (0, rep))
    monkeypatch.setattr(orch, "say", lambda *a, **k: None)
    summary: dict = {}
    assert orch.verify(object(), verbose=False, summary=summary) is rep  # type: ignore[arg-type]
    assert summary["verify"] == orch.summarize_verify(rep)
    assert orch.verify(object(), verbose=False) is rep  # type: ignore[arg-type] (no summary)


def test_save_verify_report_keeps_each_whole_report_when_asked(tmp_path, monkeypatch) -> None:
    """Phase 4 (owner, 2026-12-20): the smoke's whole verify JSON goes with the evidence."""
    from e2e.orchestrator import VERIFY_REPORT_DIR_ENV, save_verify_report

    rep = {"result": "PASS", "silver": {"oracle": {"verdicts": {"R4": "PASS"}}}}
    monkeypatch.delenv(VERIFY_REPORT_DIR_ENV, raising=False)
    assert save_verify_report(rep, "manifests/run_x.json") is None      # not asked: nothing
    assert not any(tmp_path.iterdir())
    monkeypatch.setenv(VERIFY_REPORT_DIR_ENV, str(tmp_path / "v"))
    f1 = save_verify_report(rep, "manifests/run_x.json")
    f2 = save_verify_report({**rep, "result": "FAIL"}, "manifests/run_x.json")
    f3 = save_verify_report(rep, "manifests/run_y.json")
    assert [f.name for f in (f1, f2, f3) if f] == [
        "verify-run_x-1.json", "verify-run_x-2.json", "verify-run_y-1.json"]
    assert json.loads(f2.read_text()) == {**rep, "result": "FAIL"}        # the whole report
    (tmp_path / "file").write_text("")
    assert save_verify_report(rep, "m.json", folder=str(tmp_path / "file")) is None  # reported
