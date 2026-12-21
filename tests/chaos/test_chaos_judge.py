"""The chaos judge must FAIL on what it exists to find (owner, 2026-12-21): a planted lost
event, a planted duplicate and a refused restart, each planted in a round that else PASSes."""

from __future__ import annotations

import copy
from dataclasses import replace
from typing import Any

import pytest

from e2e import chaos_judge as judge
from e2e.chaos_plan import KILL, RUNNING, TERM

IDS = [f"e{i:02d}" for i in range(20)]
# 20 events and 2 copies in partition 0 at offsets 100-121; two ids are late.
RUN = judge.SentRun("long run", frozenset(IDS), 22, {0: (100, 121)})
GOOD = judge.Tables(
    bronze=[(0, o) for o in range(90, 122)] + [(1, 5)],
    silver=["old1", "old2", *IDS[2:]], late=["old3", *IDS[:2]], open_dlq=["bad1"],
    control=[("q", n) for n in range(8)])
RULES = {"result": "PASS", **{r: "PASS" for r in judge.MUST_PASS},
         "R4": "not checkable: labels may not hold", "R5": "not checkable: labels may not hold",
         "R11": "PASS", "R15": "not checkable: the run has no bad copies"}


def stop(i: int, signal: str = KILL, **over: Any) -> dict[str, Any]:
    return {"i": i, "when": RUNNING, "delay_s": 9.0, "signal": signal, "refused": [],
            "not_started": None, "running_before": True, "oom_killed": False,
            "exit_code": 137 if signal == KILL else 0, "handler_in_place": True, "changed": [],
            "landed": ["idle"], "memory": {"over_thresholds": []}, **over}


def round_with(tables: judge.Tables = GOOD, **over: Any) -> dict[str, Any]:
    """A round's evidence, judged from these tables as e2e.chaos does it."""
    ev: dict[str, Any] = {
        "planned_stops": 10, "stops": [stop(i) for i in range(1, 11)],
        "last_start": {"refused": [], "not_started": None, "memory": {"over_thresholds": []}},
        "final_stop": {"exit_code": 0, "oom_killed": False}, "not_idle": [],
        "lake_problems": judge.lake_problems(tables), "gold_problems": [],
        "runs": [{"name": RUN.name, "counts": judge.count_run(RUN, tables), "verify_exit": 0,
                  "rules": dict(RULES)}]}
    ev.update(over)
    return ev


def problems(ev: dict[str, Any]) -> str:
    return "\n".join(judge.round_problems(ev))


def test_a_good_round_passes() -> None:
    assert judge.round_problems(round_with()) == []


# --- planted lost events -----------------------------------------------------------------

@pytest.mark.parametrize("table", ["silver", "late"])
def test_a_lost_event_fails_the_round(table: str) -> None:
    gone = IDS[7] if table == "silver" else IDS[1]
    t = replace(GOOD, **{table: [x for x in getattr(GOOD, table) if x != gone]})
    text = problems(round_with(t))
    assert "LOST: 1 of 20" in text and gone in text


def test_a_message_lost_before_bronze_fails_the_round() -> None:
    t = replace(GOOD, bronze=[x for x in GOOD.bronze if x != (0, 110)])
    assert "LOST: bronze has 21 rows for 22" in problems(round_with(t))


def test_a_good_event_left_in_the_dlq_fails_the_round() -> None:
    t = replace(GOOD, open_dlq=["bad1", IDS[3]])
    assert "open in the DLQ" in problems(round_with(t))


# --- planted duplicates --------------------------------------------------------------------

def test_a_duplicate_in_silver_fails_the_round() -> None:
    text = problems(round_with(replace(GOOD, silver=[*GOOD.silver, IDS[7]])))
    assert "DUPLICATE: 1 ids have more than one row" in text
    assert "DUPLICATE event_id in silver" in text


def test_an_event_in_silver_and_late_fails_the_round() -> None:
    text = problems(round_with(replace(GOOD, late=[*GOOD.late, IDS[7]])))
    assert "in silver and in late" in text and "more than one row" in text


def test_a_message_twice_in_bronze_fails_the_round() -> None:
    text = problems(round_with(replace(GOOD, bronze=[*GOOD.bronze, (0, 110)])))
    assert "DUPLICATE Kafka offset in bronze" in text
    assert "DUPLICATE: bronze has 23 rows for 22" in text


def test_a_duplicate_of_an_older_run_fails_the_round_too() -> None:
    text = problems(round_with(replace(GOOD, silver=[*GOOD.silver, "old1"])))
    assert "DUPLICATE event_id in silver" in text


def test_two_control_rows_for_one_batch_fail_the_round() -> None:
    text = problems(round_with(replace(GOOD, control=[*GOOD.control, ("q", 4)])))
    assert "DUPLICATE control row for a batch" in text


def test_a_loss_hidden_by_a_duplicate_fails_twice() -> None:
    """The row count is right (20 rows for 20 ids); the ids are not."""
    rows = [IDS[8] if x == IDS[7] else x for x in GOOD.silver]
    text = problems(round_with(replace(GOOD, silver=rows)))
    assert "LOST: 1 of 20" in text and "more than one row" in text


# --- a refused restart, and other bad stops --------------------------------------------------

REFUSAL = '{"level":"ERROR","msg":"start-up refused","reason":"control table is behind"}'


def test_a_refused_restart_fails_the_round() -> None:
    bad = stop(4, refused=[REFUSAL], not_started="refused", exit_code=1)
    ev = round_with(stops=[stop(1), stop(2), stop(3), bad], halted="stop 4", runs=None)
    text = problems(ev)
    assert "stop 4: the job refused or failed its start" in text and "control table" in text


def test_a_refusal_fails_even_if_everything_else_is_right() -> None:
    ev = round_with()
    ev["stops"][3]["refused"] = [REFUSAL]
    assert "stop 4: the job refused" in problems(ev)


def test_a_refused_last_start_fails_the_round() -> None:
    ev = round_with(last_start={"refused": [REFUSAL], "not_started": "refused"})
    assert "last start: the job refused" in problems(ev)


@pytest.mark.parametrize(("rec", "text"), [
    (stop(1, exit_code=1, running_before=False), "ended on its own before the stop"),
    (stop(1, oom_killed=True), "OOM"),
    (stop(1, exit_code=0), "after SIGKILL, expected 137"),
    (stop(1, TERM, exit_code=137), "after SIGTERM, expected 0"),
    (stop(1, TERM, exit_code=1), "after SIGTERM, expected 0"),
    (stop(1, unreadable=["DeltaLogError('gap')"]), "does not read"),
    (stop(1, memory={"over_thresholds": ["container peak 2.9 GiB > 2.8"]}), "memory line"),
])
def test_other_bad_stops(rec: dict[str, Any], text: str) -> None:
    assert text in "\n".join(judge.stop_problems(rec))


def test_exit_143_only_before_the_handlers_are_in_place() -> None:
    early = stop(1, TERM, exit_code=143, handler_in_place=False)
    assert judge.stop_problems(early) == [] and judge.early_143(early)
    for change in ({"handler_in_place": True}, {"changed": ["silver: v1 -> v2"]},
                   {"signal": KILL}, {"oom_killed": True}):
        assert judge.stop_problems({**early, **change})


def test_handler_in_place_reads_the_jobs_log() -> None:
    assert not judge.handler_in_place(["WARN NativeCodeLoader", '{"msg":"job starting"}'])
    assert judge.handler_in_place(['{"msg": "start-up step done", "step": "lease check"}'])
    assert judge.handler_in_place(['{"msg": "stop requested", "signal": "SIGTERM"}'])


# --- verify's report, gold, and an unfinished round --------------------------------------------

@pytest.mark.parametrize(("rule", "value"), [
    ("R0", "FAIL"), ("R9", "FAIL"), ("R12", "not checkable: x"), ("R14", None),
    ("R4", "FAIL"), ("R5", "FAIL"), ("R11", "FAIL"), ("R15", "FAIL"), ("result", "FAIL")])
def test_a_failed_rule_fails_the_round(rule: str, value: Any) -> None:
    ev = round_with()
    ev["runs"][0]["rules"][rule] = value
    assert judge.round_problems(ev)


def test_a_rule_that_must_be_judged_may_not_be_uncheckable() -> None:
    ev = round_with()
    ev["runs"][0]["must_also"] = ["R15"]
    assert "R15 'not checkable" in problems(ev)


@pytest.mark.parametrize("change", [
    {"gold_problems": ["R13 FAIL"]}, {"gold_problems": None}, {"lake_problems": None},
    {"runs": []}, {"final_stop": None}, {"last_start": None}, {"halted": "interrupted"},
    {"not_idle": ["silver: P 8 > C 7"]}, {"stops": [stop(1)]},
    {"final_stop": {"exit_code": 1, "oom_killed": False}}])
def test_an_unfinished_or_unjudged_round_never_passes(change: dict[str, Any]) -> None:
    ev = copy.deepcopy(round_with())
    ev.update(change)
    assert judge.round_problems(ev)
