"""Whole chaos rounds through e2e.chaos.play, with a fake job, clock, Kafka and lake.

The fakes are in tests/chaos_fakes.py. Each test plants one thing and checks that the round
halts there, or FAILs in the judging, and that the job is never started again after a halt."""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from common.manifest_reader import Wire
from e2e import chaos
from e2e import chaos_plan as plan
from e2e.orchestrator import EXIT_PASS, EXIT_SETUP, EXIT_VERIFY, Abort
from tests.chaos_fakes import QUERY, FakeOps


@pytest.fixture(autouse=True)
def _plain_rules(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(chaos, "rule_verdicts", lambda report: report["rules"])


def play(n: int, **plant: Any) -> tuple[int, dict[str, Any], FakeOps]:
    ops, rnd = FakeOps(**plant), plan.ROUNDS[n]
    ev: dict[str, Any] = {"round": n, "seed": rnd.seed, "stops": []}
    return chaos.play(rnd, ops, ev), ev, ops


@pytest.mark.parametrize("n", sorted(plan.ROUNDS))
def test_a_good_round_passes(n: int) -> None:
    code, ev, ops = play(n)
    assert ev["problems"] == [] and code == EXIT_PASS
    assert [(s["i"], s["signal"], s["delay_s"]) for s in ev["stops"]] == [
        (s.i, s.signal, s.delay_s) for s in plan.draw(plan.ROUNDS[n])]
    assert not ops.up and ev["final_stop"]["exit_code"] == 0
    json.dumps(chaos.summary_of(ev), default=str)
    seeds = [plan.ROUNDS[n].data_seed(k) for k in range(1, 5)]
    names = [r["name"] for r in ev["runs"]]
    if n == 2:
        assert names == ["pair", "smoke-config run 1", "smoke-config run 2", "smoke-config run 3"]
        assert ops.starts == 12 and ops.gold_on == seeds[3]       # phase 1, ten stops, the last
        assert ops.sent_while_up == []                            # everything sent while down
        assert ev["pair"]["checks"]["resolved"] == {"silver": 4, "late": 0}
    elif n == 7:
        assert names == ["version 1", "version 2", "smoke-config run 2"]
        assert ops.backgrounds == [(seeds[0], ("--event-schema", "1"), False),
                                   (seeds[1], ("--event-schema", "2"), False)]
        assert ops.starts == 11 and ops.gold_on == seeds[2]
        assert 1 < ev["version_2_from_stop"] <= plan.STOPS       # kills on both sides of it
    else:
        assert names == ["long run", "smoke-config run 1"]
        assert ops.starts == 11 and ops.gold_on == seeds[1]
        assert ops.background == (plan.CHAOS_CONFIG, seeds[0],
                                  plan.BACKFILL_ARGS if n == 4 else ())


def test_the_switch_does_not_begin_when_the_rules_refuse_version_2() -> None:
    ops = FakeOps(rules_version=2)
    with pytest.raises(Abort, match="QUALITY_RULES_VERSION=3") as no:
        chaos.play(plan.ROUNDS[7], ops, {"round": 7, "seed": 0, "stops": []})
    assert no.value.code == EXIT_SETUP and ops.starts == 0 and ops.kafka == []


def test_a_switch_that_no_kill_follows_is_a_problem() -> None:
    code, ev, ops = play(7, long_run_s=1e5)
    assert code == EXIT_VERIFY and any("no kill came after" in p for p in ev["problems"])
    assert len(ops.backgrounds) == 1


def test_an_avro_run_must_have_its_bytes_checked() -> None:
    ops, ev = FakeOps(), {"stops": []}
    wire = Wire("avro", 1, 1, "f", None, None)
    m = replace(ops.manifest(5, 0, 0), wire=wire)
    chaos.judge_data(ops, ev, [("version 1", m)])
    assert ev["runs"][0]["must_also"] == ["R16"]
    chaos.judge_data(ops, ev, [("old", replace(m, wire=None))])
    assert "must_also" not in ev["runs"][0]


def test_the_stops_happen_at_the_drawn_moments() -> None:
    _, ev, _ = play(1)
    for s in ev["stops"]:
        after = s["delay_s"] if s["when"] == plan.STARTUP else QUERY["silver"] + s["delay_s"]
        assert s["sent_after_start_s"] == pytest.approx(after, abs=0.6)
        assert s["landed"] == [plan.STARTUP] or s["when"] == plan.RUNNING


def test_a_long_run_that_outlives_the_stops_is_waited_for() -> None:
    code, ev, ops = play(1, long_run_s=5000.0)
    assert code == EXIT_PASS and ev["long_run_still_sending_at_last_stop"]
    assert ops.sent_while_up == [str(plan.ROUNDS[1].data_seed(2))]   # the smoke run, after it


def test_kills_land_inside_silver_batches() -> None:
    _, ev, _ = play(1)
    inside = [s for s in ev["stops"] if "silver batch" in s["landed"]]
    assert inside and all(s["last_write"] == "none" for s in inside)
    assert plan.coverage(ev["stops"])["counts"][plan.STARTUP] == 2


def test_a_round_reports_a_kill_inside_the_valid_copies_batch() -> None:
    _, ev, played = play(2)
    pair = ev["pair"]
    assert pair["valid_copy_batches"] == [9]                # stop 5 came after that batch
    assert pair["killed_with_valid_copies"] == []
    # The same batch, killed while it was in flight, is reported with its stop.
    ev["stops"][4].update(landed=["silver batch"], last_write="silver")
    ev["stops"][4]["silver"]["P"] = 9
    assert played.pair_manifest is not None
    assert chaos.judge_pair(played.pair_manifest, played, ev) == []
    assert pair["killed_with_valid_copies"] == [{"stop": 5, "batch": 9, "last_write": "silver"}]


# --- planted faults --------------------------------------------------------------------------

@pytest.mark.parametrize("n", [1, 2, 3])
def test_a_planted_lost_event_fails_the_round(n: int) -> None:
    code, ev, _ = play(n, lose=f"{plan.ROUNDS[n].data_seed(1)}-3")
    assert code == EXIT_VERIFY and any("LOST: 1 of" in x for x in ev["problems"])


@pytest.mark.parametrize("n", [1, 2, 3])
def test_a_planted_duplicate_fails_the_round(n: int) -> None:
    code, ev, _ = play(n, double=f"{plan.ROUNDS[n].data_seed(1)}-3")
    assert code == EXIT_VERIFY
    assert any("DUPLICATE event_id in silver" in x for x in ev["problems"])


@pytest.mark.parametrize("start", [1, 3, 10, 11])
def test_a_refused_restart_halts_the_round(start: int) -> None:
    code, ev, ops = play(3, refuse_start=start)
    if start == 10:                              # a start-up stop at 33.98 s: the log has it
        assert plan.draw(plan.ROUNDS[3])[9].when == plan.STARTUP
    assert code == EXIT_VERIFY and any("refused" in x for x in ev["problems"])
    assert ops.starts == start and "runs" not in ev          # nothing started, nothing judged


def test_a_refused_first_phase_ends_the_waiting_simulator() -> None:
    code, ev, ops = play(2, refuse_start=1)
    assert code == EXIT_VERIFY and ops.starts == 1
    assert any("refused" in x for x in ev["problems"])
    code, _, ops = play(2, refuse_start=3)
    assert code == EXIT_VERIFY and ops.starts == 3
    assert ops.gated is not None and ops.gated.killed


@pytest.mark.parametrize(("plant", "text"), [
    ({"dies_in_start": 4}, "ended on its own before the stop"),
    ({"oom_at_start": 5}, "OOM"),
    ({"never_rests": True}, "not at rest"),
    ({"rules": {"R9": "FAIL", "result": "FAIL"}}, "R9 'FAIL'"),
    ({"gold": "R13 FAIL"}, "R13 FAIL")])
def test_other_planted_problems_fail_the_round(plant: dict[str, Any], text: str) -> None:
    code, ev, _ = play(1, **plant)
    assert code == EXIT_VERIFY and any(text in x for x in ev["problems"]), ev["problems"]


def test_valid_copies_that_resolve_nothing_fail_the_round() -> None:
    code, ev, _ = play(2, no_resolutions=True)
    assert code == EXIT_VERIFY and any("0 resolutions, want 1" in x for x in ev["problems"])


def test_a_bug_in_the_harness_never_passes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(chaos, "judge_data", lambda *a: 1 / 0)
    code, ev, _ = play(1)
    assert code == EXIT_VERIFY and "ZeroDivisionError" in ev["halted"]


def test_a_halt_on_the_last_read_keeps_its_traceback_and_never_passes(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """S7.3: the closing lake_state raised (a 0-byte orphan) and only the error's text was
    kept. The round still fails, and now the evidence says where the error came from."""
    calls: list[int] = []

    def lake_state(self: FakeOps) -> dict[str, Any]:
        calls.append(1)
        if len(calls) > 1:                                  # the start's read works
            raise ValueError("Parquet file size is 0 bytes")
        return {}

    monkeypatch.setattr(FakeOps, "lake_state", lake_state)
    code, ev, _ = play(1)
    assert code == EXIT_VERIFY
    assert ev["problems"] == ["the round halted: ValueError('Parquet file size is 0 bytes')"]
    assert ev["gold_problems"] == [] and "tables_after" not in ev
    assert "in judge_data" in ev["halt_traceback"] and "lake_state()" in ev["halt_traceback"]


def test_a_round_that_cannot_begin_is_not_judged() -> None:
    with pytest.raises(Abort):
        play(1, not_idle=True)


def test_a_round_runs_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                           capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(chaos, "MANIFESTS", tmp_path)
    monkeypatch.setattr(chaos, "Ops", lambda topic: pytest.fail("the round began"))
    (tmp_path / f"run_20261222T000000Z_seed{plan.ROUNDS[2].data_seed(3)}.json").write_text("{}")
    assert chaos.main(["--round", "2"]) == EXIT_SETUP
    assert "a round runs once" in capsys.readouterr().out


def test_dry_run_and_coverage_need_no_docker(tmp_path: Path,
                                             capsys: pytest.CaptureFixture[str]) -> None:
    assert chaos.main(["--round", "2", "--dry-run"]) == EXIT_PASS
    f = tmp_path / "r.json"
    f.write_text(json.dumps({"round": 1, "stops": [{"landed": ["silver batch"]}] * 10}))
    assert chaos.main(["--coverage", str(f)]) == EXIT_PASS
    assert '"round_4_needed": true' in capsys.readouterr().out


def test_a_bad_data_run_is_refused_by_the_count() -> None:
    m = FakeOps().deliver(1, 2)
    object.__setattr__(m, "bad_data", object())
    with pytest.raises(chaos.Halt, match="bad-data run"):
        chaos.sent_run("x", m)
