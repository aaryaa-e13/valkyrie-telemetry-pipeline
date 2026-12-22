"""Round 6, the final gate's short chaos round (e2e/chaos_gate.py, D4.9), with the fake broker."""

from __future__ import annotations

import json
from typing import Any

import pytest

from e2e import chaos, chaos_gate
from e2e import chaos_judge as judge
from e2e import chaos_plan as plan
from e2e.orchestrator import EXIT_PASS, EXIT_VERIFY
from tests.chaos.test_chaos_broker import BrokerFake

ROUND = plan.GATE_ROUND
LONG = ROUND.data_seed(1)

# Drawn once from Random(20261226) and committed before the round (plan section 14).
PINNED = [(plan.RUNNING, 39.03), (plan.STARTUP, 34.19), (plan.RUNNING, 48.36),
          (plan.RUNNING, 25.82), (plan.RUNNING, 48.02)]


def test_the_gate_round_draws_its_pinned_stops() -> None:
    stops = plan.draw(ROUND)
    assert (ROUND.number, ROUND.seed) == (6, 20261226) and ROUND.number not in plan.ROUNDS
    assert [(s.when, s.delay_s) for s in stops] == PINNED and plan.draw(ROUND) == stops
    assert {s.signal for s in stops} == {plan.KILL} and [s.i for s in stops] == [1, 2, 3, 4, 5]
    assert [(b.i, b.when, b.how) for b in plan.GATE_BROKER_STOPS] == [
        (1, plan.BACKLOG, plan.RESTART), (2, plan.BACKLOG, plan.RESTART)]
    used = [r.data_seed(k) for r in (*plan.ROUNDS.values(), plan.BROKER_ROUND)
            for k in range(1, 5)]
    assert not set(used) & {ROUND.data_seed(k) for k in range(1, 5)}


@pytest.fixture(autouse=True)
def _plain_rules(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(chaos, "rule_verdicts", lambda report: report["rules"])


def play(**plant: Any) -> tuple[int, dict[str, Any], BrokerFake]:
    ops = BrokerFake(**plant)
    ev: dict[str, Any] = {"round": 6, "seed": ROUND.seed, "stops": []}
    code = chaos.play(ROUND, ops, ev, chaos_gate.run_round, judge.gate_round_problems)
    json.dumps(chaos_gate.summary_of(ev), default=str)
    return code, ev, ops


def test_a_good_gate_round_passes() -> None:
    code, ev, ops = play()
    assert ev["problems"] == [] and code == EXIT_PASS
    assert [(s["when"], s["delay_s"]) for s in ev["stops"]] == PINNED
    assert [s["exit_code"] for s in ev["stops"]] == [137] * 5
    broker = ev["broker"]
    assert [s["exit_codes"] for s in broker["stops"]] == [[143], [143]]
    assert all(s["exercised"] and s["unread"] == 5 for s in broker["stops"])
    assert [r["name"] for r in ev["runs"]] == ["long run", "smoke-config run 1",
                                               "smoke-config run 2"]
    assert all("kafka" in r for r in ev["runs"])
    assert ops.closed and not ops.up and ops.kafka_up
    out = chaos_gate.summary_of(ev)
    assert out["mode"] == "chaos-gate" and len(out["stops"]) == 5
    assert [s["exercised"] for s in out["broker"]["stops"]] == [True, True]


def test_both_restarts_are_sent_while_bronze_reads() -> None:
    """Aimed: right after the backlog's batch was planned, about 1.3 s after "query started"."""
    _, ev, _ = play()
    for stop, start in zip(ev["broker"]["stops"], ev["broker"]["job_starts"][1:], strict=True):
        assert 31.3 < stop["sent_at"] - start["started_at"] < 32.0


def test_a_batch_that_is_never_planned_halts(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(BrokerFake, "bronze_batches",
                        lambda self: chaos_gate.CheckpointState("b", 7, 7))
    code, ev, _ = play()
    assert code == EXIT_VERIFY and "did not plan a batch" in ev["halted"]


def test_batch_0_counts_as_planned() -> None:
    class Ops:
        def bronze_batches(self) -> chaos_gate.CheckpointState:
            return chaos_gate.CheckpointState("b", 0, None)

        def now(self) -> float:
            return 0.0

    chaos_gate.wait_batch_planned(Ops(), None, None)        # type: ignore[arg-type]


def test_a_restart_that_came_too_late_is_reported_not_failed() -> None:
    code, ev, _ = play(too_late=(2,))
    assert code == EXIT_PASS
    assert [s["exercised"] for s in ev["broker"]["stops"]] == [True, False]


@pytest.mark.parametrize(("plant", "text"), [
    ({"lose": f"{LONG}-3"}, "LOST by the job: 1"),
    ({"kafka_loses": f"{LONG}-3"}, "LOST by Kafka: 1"),
    ({"double": f"{LONG}-3"}, "DUPLICATE event_id in silver"),
    ({"codes": {1: 137}}, "not proven: exit codes [137]"),
    ({"refuse_start": 3}, "the job refused or failed its start"),
    ({"job_dies": {2: 2}}, "ended on its own with exit 2"),
    ({"rules": {"result": "FAIL", "R0": "FAIL"}}, "R0 'FAIL'"),
    ({"gold": "gold is wrong"}, "gold is wrong")])
def test_every_planted_fault_fails_the_gate_round(plant: dict[str, Any], text: str) -> None:
    code, ev, _ = play(**plant)
    assert code == EXIT_VERIFY and any(text in x for x in ev["problems"]), ev["problems"]


def test_a_round_without_its_broker_part_cannot_pass() -> None:
    _, ev, _ = play()
    broken = {k: v for k, v in ev.items() if k != "broker"}
    assert "no broker restarts in the evidence" in judge.gate_round_problems(broken)
    short = {**ev, "broker": {**ev["broker"], "stops": ev["broker"]["stops"][:1]}}
    assert "1 broker stops ran, 2 were planned" in judge.gate_round_problems(short)
