"""e2e/smoke_replay.py judges and bench/cgroup_sampler.py (pure parts; D3.8)."""

from __future__ import annotations

import copy
from types import SimpleNamespace
from typing import Any

import pytest

from bench import cgroup_sampler as cg
from e2e import smoke_replay as sr

RID = "rp-run1"
GIB = 1024 ** 3


def _bad() -> Any:
    events = {"s1": SimpleNamespace(kind="new_region"), "s2": SimpleNamespace(kind="new_region"),
              "t1": SimpleNamespace(kind="bad_team"), "k1": SimpleNamespace(kind="malformed_json")}
    return SimpleNamespace(bad_events=events)


def _report() -> dict[str, Any]:
    verdicts = {r: "PASS" for r in sr.AFTER_RULES}
    return {"result": "PASS", "silver": {
        "consistency": {"checkable": True},
        "oracle": {"verdicts": {r: "PASS" for r in sr.R6_RULES}},
        "dlq": {"verdicts": verdicts, "cut_source": f"replay {RID}",
                "r12": {"resolved_ids_by_replay": {RID: ["old-sea", "s1", "s2"]}}}}}


FIELDS = {"msg": "replay completed", "replay_id": RID,
          "counts": {"selected": 5, "passed": 3, "to_silver": 2, "to_late": 1,
                     "still_rejected": 2, "not_replayable_keyless": 0}}


def test_after_a_correct_replay_passes() -> None:
    code, problems, ev = sr.judge_after(_report(), _bad(), RID, FIELDS)
    assert (code, problems) == (0, [])
    assert (ev["sea_events"], ev["sea_resolved"], ev["resolved_by_this_replay"]) == (2, 2, 3)


def test_a_failed_rule_is_exit_1() -> None:
    rep = _report()
    rep["result"] = "FAIL"
    rep["silver"]["dlq"]["verdicts"]["R12"] = "FAIL"
    code, problems, _ = sr.judge_after(rep, _bad(), RID, FIELDS)
    assert code == 1 and any("R12 FAIL" in p for p in problems)


def test_r6_fail_is_exit_1() -> None:
    rep = _report()
    rep["silver"]["oracle"]["verdicts"]["R6a"] = "FAIL"
    assert sr.judge_after(rep, _bad(), RID, FIELDS)[0] == 1


@pytest.mark.parametrize("rule", ["R12", "R14", "R9"])
def test_not_checkable_is_exit_2(rule: str) -> None:
    rep = _report()
    rep["silver"]["dlq"]["verdicts"][rule] = "not checkable: x"
    assert sr.judge_after(rep, _bad(), RID, FIELDS)[0] == 2


def test_a_sea_event_left_open_fails() -> None:
    rep = _report()
    rep["silver"]["dlq"]["r12"]["resolved_ids_by_replay"][RID] = ["s1"]
    code, problems, _ = sr.judge_after(rep, _bad(), RID, {**FIELDS, "counts": {
        **FIELDS["counts"], "passed": 1}})
    assert code == 1 and "not resolved" in problems[0]


def test_another_bad_event_of_the_run_resolved_fails() -> None:
    rep = _report()
    rep["silver"]["dlq"]["r12"]["resolved_ids_by_replay"][RID] += ["t1"]
    code, problems, _ = sr.judge_after(rep, _bad(), RID, {**FIELDS, "counts": {
        **FIELDS["counts"], "passed": 4}})
    assert code == 1 and "other bad events" in problems[0]


def test_passed_differs_from_verify_fails() -> None:
    code, problems, _ = sr.judge_after(_report(), _bad(), RID,
                                       {**FIELDS, "counts": {**FIELDS["counts"], "passed": 4}})
    assert code == 1 and "passed 4" in problems[0]


def test_the_newest_cut_must_be_this_replays() -> None:
    rep = _report()
    rep["silver"]["dlq"]["cut_source"] = "control batch 9"
    assert sr.judge_after(rep, _bad(), RID, FIELDS)[0] == 1


@pytest.mark.parametrize("counts", [{"selected": 0, "passed": 0}, {"selected": 3, "passed": 0}])
def test_nothing_selected_or_passed_is_incomplete(counts: dict[str, int]) -> None:
    assert sr.judge_after(_report(), _bad(), RID, {**FIELDS, "counts": counts})[0] == 6


def test_no_sea_event_in_the_run_is_incomplete() -> None:
    bad = _bad()
    bad.bad_events = {k: v for k, v in bad.bad_events.items() if v.kind != "new_region"}
    assert sr.judge_after(_report(), bad, RID, FIELDS)[0] == 6


PROBE = {"exit_code": 2, "message_ok": True, "query_started": False, "state_unchanged": True,
         "refused_lines": ["..."]}


def test_a_good_probe_passes() -> None:
    assert sr.judge_probe(PROBE, RID) == []


@pytest.mark.parametrize(("change", "text"), [
    ({"exit_code": 0}, "exited 0"), ({"message_ok": False}, "writer lease held by"),
    ({"query_started": True}, "the job started"), ({"state_unchanged": False}, "changed")])
def test_probe_failures(change: dict[str, Any], text: str) -> None:
    problems = sr.judge_probe({**PROBE, **change}, RID)
    assert len(problems) == 1 and text in problems[0]


REP = {"exit_code": 0, "lease": "released", "replay": dict(FIELDS),
       "states": [{"committed": 7}, {"committed": 7}]}


def test_replay_report_checks() -> None:
    assert sr.judge_replay(REP, RID, again=False) == []
    again = copy.deepcopy(REP)
    again["replay"]["msg"] = "replay already completed"
    assert sr.judge_replay(again, RID, again=True) == []
    assert sr.judge_replay(REP, RID, again=True)          # wrong log line
    assert sr.judge_replay({**REP, "lease": "kept"}, RID, again=False)
    assert sr.judge_replay({**REP, "states": [{"committed": 7}, {"committed": 8}]}, RID,
                           again=False)
    assert "exit 2" in sr.judge_replay({**REP, "exit_code": 2, "refused": "x"}, RID,
                                       again=False)[0]


def test_same_id_again_needs_no_version_change_and_r12_pass() -> None:
    v = {"silver": 3, "late": 2}
    rep = _report()
    assert sr.judge_again(v, dict(v), rep) == []
    assert sr.judge_again(v, {"silver": 4, "late": 2}, rep) == ["silver: version 3 -> 4"]
    rep["silver"]["dlq"]["verdicts"]["R12"] = "FAIL"
    assert sr.judge_again(v, dict(v), rep) == ["R12 FAIL after the second replay"]


def _doc(**job: Any) -> dict[str, Any]:
    return {"memory": {"container_peak_gib": 2.1, "heap_peak_gib": 0.6, "gc_share": 0.01,
                       "container_state": {"oom_killed": False, "exit_code": 2}},
            "containers": {"containers": {
                "valkyrie-spark": {"peak_gib": 2.2, "oom_kills": 0, "swap_peak_max": 0,
                                   "swap_current_max": 0, **job},
                "valkyrie-spark-tools-run-1": {"peak_gib": 1.9, "oom_kills": 0},
                "valkyrie-spark-batch-run-1": {"peak_gib": 1.95, "oom_kills": 0,
                                               "swap_peak_max": 10}},
                "laptop_sum_max_gib": 5.9, "sum_of_peaks_gib": 7.0}}


def test_memory_lines_batch_peaks_and_the_laptop_sum_are_reported_only() -> None:
    stops, rep = sr.memory_lines(_doc(), heap_bytes=GIB // 2)
    assert stops == []
    assert rep["spark_batch_heap_gib"] == 0.5 and rep["laptop_sum_max_gib"] == 5.9


@pytest.mark.parametrize(("doc", "text"), [
    (lambda d: d["memory"].update(container_peak_gib=2.81), "job container peak"),
    (lambda d: d["memory"].update(gc_share=0.11), "job GC"),
    (lambda d: d["memory"]["container_state"].update(exit_code=137), "job OOM"),
    (lambda d: d["containers"]["containers"]["valkyrie-spark"].update(swap_peak_max=4096),
     "job swap"),
    (lambda d: d["containers"]["containers"]["valkyrie-spark-batch-run-1"].update(
        oom_kills=1), "spark-batch-run-1: OOM"),
    (lambda d: d["containers"]["containers"]["valkyrie-spark-tools-run-1"].update(
        oom_kills=1), "spark-tools-run-1: OOM"),
    (lambda d: d["containers"]["containers"].update(
        {"valkyrie-spark-gold-run-1": {"peak_gib": 1.2, "oom_kills": 1}}),
     "spark-gold-run-1: OOM"),                                     # slice 4
    (lambda d: d["containers"]["containers"].update(
        {"valkyrie-fault-gold_after_tables-1": {"peak_gib": 1.2, "oom_kills": 1}}),
     "fault-gold_after_tables-1: OOM"),                            # slice 5
])
def test_memory_stop_lines(doc: Any, text: str) -> None:
    d = _doc()
    doc(d)
    stops, _ = sr.memory_lines(d)
    assert len(stops) == 1 and text in stops[0], stops


def test_job_gc_from_the_read_before_the_stop() -> None:
    d = _doc()
    d["memory"].pop("gc_share")
    assert sr.memory_lines(d)[0] == ["job GC not measured (never PASS)"]
    jvm = {"measured": True, "gc_ms": 150, "uptime_ms": 1000, "heap_peak_bytes": GIB}
    assert sr.memory_lines(d, job_jvm=jvm)[0] == ["job GC 15.0% > 10 %"]
    jvm["gc_ms"] = 20
    assert sr.memory_lines(d, job_jvm=jvm)[0] == []


# --- bench/cgroup_sampler.py ----------------------------------------------------------------

LINE = "current=100 peak=150 anon=80 swap_current=0 swap_peak=0 oom_kill=0"


def test_parse_reads_every_field_or_none() -> None:
    assert cg.parse(LINE) == {"current": 100, "peak": 150, "anon": 80, "swap_current": 0,
                              "swap_peak": 0, "oom_kill": 0}
    assert cg.parse("current=100 peak=150") is None
    assert cg.parse(LINE.replace("anon=80", "anon=")) is None


def test_sampler_keeps_maxima_and_the_largest_sum_at_one_moment() -> None:
    ticks = iter([
        {"valkyrie-spark": "current=100 peak=100 anon=50 swap_current=0 swap_peak=0 oom_kill=0",
         "valkyrie-kafka": "current=10 peak=10 anon=5 swap_current=0 swap_peak=0 oom_kill=0"},
        {"valkyrie-spark": "current=60 peak=120 anon=40 swap_current=0 swap_peak=0 oom_kill=0",
         "valkyrie-kafka": "current=30 peak=40 anon=5 swap_current=0 swap_peak=0 oom_kill=0",
         "valkyrie-spark-batch-run-1":
             "current=90 peak=95 anon=70 swap_current=0 swap_peak=7 oom_kill=1"},
    ])
    state: dict[str, Any] = {"now": {}}
    n = {"i": 0}

    def stop() -> bool:
        try:
            state["now"] = next(ticks)
            n["i"] += 1
            return False
        except StopIteration:
            return True

    rep = cg.sample_until(stop, 0, names=lambda: list(state["now"]),
                          reader=lambda c: cg.parse(state["now"][c]),
                          limiter=lambda c: 2 * GIB, sleep=lambda s: None, now=lambda: "t")
    j = rep.to_json()
    assert j["ticks"] == 2 and rep.laptop_sum_max == 180        # 60 + 30 + 90 > 100 + 10
    s, b = j["containers"]["valkyrie-spark"], j["containers"]["valkyrie-spark-batch-run-1"]
    assert (s["current_max"], s["peak_max"], s["anon_max"], s["samples"]) == (100, 120, 50, 2)
    assert (b["oom_kills"], b["swap_peak_max"], b["limit_bytes"]) == (1, 7, 2 * GIB)
    assert j["sum_of_peaks_gib"] == round((120 + 40 + 95) / GIB, 3)


def test_file_is_optional_and_split_at_the_highest_current() -> None:
    """Phase 4 slice 5b: memory.stat's file (page cache) is kept apart from anon; a reading
    without it (or with it empty) is still a sample."""
    assert cg.parse(LINE + " file=7")["file"] == 7                       # type: ignore[index]
    assert "file" not in (cg.parse(LINE + " file=") or {})
    assert cg.parse(LINE + " file=") is not None
    assert "file=$(awk" in cg.READ_CMD and "memory.stat" in cg.READ_CMD
    c = cg.Container("valkyrie-kafka")
    for line in ("current=50 peak=50 anon=10 swap_current=0 swap_peak=0 oom_kill=0 file=30",
                 "current=90 peak=90 anon=20 swap_current=0 swap_peak=0 oom_kill=0 file=60",
                 "current=70 peak=90 anon=40 swap_current=0 swap_peak=0 oom_kill=0 file=80",
                 "current=80 peak=90 anon=30 swap_current=0 swap_peak=0 oom_kill=0"):
        parsed = cg.parse(line)
        assert parsed is not None
        c.add(parsed)
    assert (c.anon_max, c.file_max, c.current_max) == (40, 80, 90)
    assert c.at_current_max == {"current": 90, "anon": 20, "file": 60}
    rep = cg.Report(containers={"valkyrie-kafka": c})
    j = rep.to_json()["containers"]["valkyrie-kafka"]
    assert j["file_gib"] == round(80 / GIB, 3)
    assert j["at_current_max_gib"] == {"current": round(90 / GIB, 3), "anon": round(20 / GIB, 3),
                                       "file": round(60 / GIB, 3)}
    assert cg.Container("x").file_max is None


def test_a_failed_read_is_counted_not_sampled() -> None:
    calls = iter([False, True])
    rep = cg.sample_until(lambda: next(calls), 0, names=lambda: ["valkyrie-x"],
                          reader=lambda c: None, limiter=lambda c: None,
                          sleep=lambda s: None)
    assert (rep.errors, rep.containers) == (1, {})
