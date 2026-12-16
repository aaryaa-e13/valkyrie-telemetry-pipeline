"""Phase 3 slice 4: e2e/smoke_gold.py judges (pure parts; plan 6.2-6.3)."""

from __future__ import annotations

from typing import Any

from e2e import smoke_gold as sg

V = {"match_results": 3, "champion_patch_stats": 3, "runs": 4}


def _rep(code: int = 0, status: str = "completed", lease: str = "released",
         **gold: Any) -> dict[str, Any]:
    return {"exit_code": code, "lease": lease, "refused": None, "gold_exit": code,
            "gold": {"msg": f"gold {status}", "status": status, **gold}}


def test_a_gold_run_needs_exit_0_its_status_and_the_lease_released() -> None:
    assert sg.judge_gold_run(_rep(), want="completed") == []
    assert sg.judge_gold_run(_rep(status="up_to_date"), want="completed") == [
        "gold status 'up_to_date', expected 'completed'"]
    assert "lease" in sg.judge_gold_run(_rep(lease="held"), want="completed")[0]
    bad = {"exit_code": 1, "refused": None, "gold": {"error": "boom"}}
    assert sg.judge_gold_run(bad, want="completed") == ["gold exit 1: boom"]


def test_the_gold_lease_probe() -> None:
    ok = {"exit_code": 2, "refused": "writer lease held by rp-9 (data/...): a replay ...",
          "gold_exit": None}
    assert sg.judge_gold_probe(ok, "rp-9", V, V) == []
    ran = {**ok, "gold_exit": 0, "exit_code": 0}
    problems = sg.judge_gold_probe(ran, "rp-9", V, {**V, "runs": 5})
    assert len(problems) == 3 and any("the gold job ran" in p for p in problems)
    assert any("writer lease held by rp-9" in p
               for p in sg.judge_gold_probe({**ok, "refused": "other"}, "rp-9", V, V))


def _verify(verdict: str = "PASS", **r13: Any) -> dict[str, Any]:
    return {"gold": {"verdicts": {"R13": verdict}, "r13": r13}}


def test_r13_must_pass_for_the_right_run_and_cut() -> None:
    assert sg.judge_r13(_verify(run_id=2, cut_source="replay rp-9"),
                        want_source="replay rp-9", want_run=2) == []
    assert sg.judge_r13(_verify(run_id=1), want_run=2) == ["R13 judged run 1, expected 2"]
    assert sg.judge_r13(_verify(cut_source="control q/4"), want_source="replay rp-9") == [
        "gold cut control q/4, expected replay rp-9"]
    assert sg.judge_r13(_verify("FAIL"))[0].startswith("R13 FAIL")
    assert sg.judge_r13({})[0].startswith("R13 None")        # no gold section: never PASS
    assert sg.judge_r13(_verify("not checkable: no gold runs table"))[0].startswith(
        "R13 not checkable")


def test_g3_up_to_date_with_no_version_change() -> None:
    assert sg.judge_up_to_date(_rep(status="up_to_date"), V, V) == []
    problems = sg.judge_up_to_date(_rep(status="completed"), V, {**V, "runs": 5})
    assert len(problems) == 2
