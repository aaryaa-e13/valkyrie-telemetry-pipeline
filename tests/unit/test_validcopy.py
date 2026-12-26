"""Phase 4 slice 5b (DECISIONS D4.5): a valid copy resolves the open DLQ entry.

Plan docs/plans/phase4-plan.md section 10. Pure tests: the two-phase send (the schedule's
split, the simulator run with a gate, the CLI and the stdin gate), the e2e handshake
(e2e.gated_send, driven by a real child process, no Docker), smoke-validcopy's config and
checks, the after_resolutions fault point and smoke-faults' pair expectations, R15's pure
check and verdict, the SUMMARY, and the job's write order (from its source).
"""

from __future__ import annotations

import ast
import dataclasses
import io
import json
import shutil
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from e2e import faults_check as fc
from e2e import smoke_validcopy as sv
from e2e.gated_send import GatedSend, GatedSendError, parse_phase1
from e2e.orchestrator import rule_verdicts, summarize_verify
from simulator.config import PACE_BACKFILL, PACE_REALTIME, load_config
from simulator.generator import generate_events, max_timeline_span_ms
from simulator.main import main as sim_main
from simulator.main import prepare_run, stdin_gate
from simulator.schedule import COPY_BAD, ORDER_BAD_FIRST, ORDER_VALID_FIRST, two_phase
from streaming import faults
from streaming import oracle_dlq as od
from tests.unit.test_mix_v5 import NOW, _cfg, _CopyProducer

ROOT = Path(__file__).resolve().parents[2]
CONFIG = sv.CONFIG
FIXTURE = ROOT / "tests/fixtures/manifests/v4_run_20261220T194059Z_seed1797795654724.json"


# --- 1. smoke-validcopy's config: every valid copy on time by construction ---------------------

def test_the_validcopy_config_span_is_below_w() -> None:
    cfg = load_config(CONFIG, env={})
    assert (cfg.pace, cfg.time_scale, cfg.late_fraction, cfg.bad_fraction, cfg.dup_fraction,
            cfg.shuffle_window_s, cfg.bad_copy_fraction) == (PACE_BACKFILL, 1.0, 0.0, 0.0, 0.0,
                                                             0.0, 0.5)
    assert max_timeline_span_ms(cfg) == 53_000            # 2 x 5 + 5 + 2 x 4 + 30 s
    assert max_timeline_span_ms(cfg) < cfg.assumed_watermark_s * 1000
    start = datetime(2026, 1, 1, tzinfo=UTC)
    spans = []
    for seed in range(200):
        times = [e.event_time for e in generate_events(dataclasses.replace(cfg, seed=seed),
                                                       start)]
        spans.append((max(times) - min(times)).total_seconds() * 1000)
    assert max(spans) <= max_timeline_span_ms(cfg)


def test_the_validcopy_config_gives_both_kinds_of_event_in_every_run() -> None:
    """About half of the events get a copy: every run (200 seeds measured) has pairs and
    unpaired events, 15-23 events and 3-16 copies: about 60 messages for the two runs."""
    cfg = load_config(CONFIG, env={})
    for seed in range(200):
        _, plan = prepare_run(dataclasses.replace(cfg, seed=seed), now=NOW)
        paired = {p.event.event_id for p in plan if p.copy == COPY_BAD}
        originals = {p.event.event_id for p in plan if p.copy is None}
        assert paired < originals, seed
        assert 15 <= len(originals) <= 23 and 3 <= len(paired) <= 16, seed


# --- 2. the two-phase split and the simulator run ------------------------------------------------

def _plan(fraction: float = 0.5, order: str = ORDER_BAD_FIRST) -> list[Any]:
    cfg = _cfg(num_matches=3, bad_copy_fraction=fraction, bad_copy_order=order)
    return prepare_run(cfg, now=NOW)[1]


@pytest.mark.parametrize("order", [ORDER_BAD_FIRST, ORDER_VALID_FIRST])
def test_two_phase_puts_the_first_message_of_every_pair_first(order: str) -> None:
    plan = _plan(order=order)
    first, rest = two_phase(plan, order)
    paired = {p.event.event_id for p in plan if p.copy == COPY_BAD}
    assert paired and len(first) == len(paired)
    assert sorted(map(id, first + rest)) == sorted(map(id, plan))        # each message once
    assert [p for p in plan if p in first] == first                       # plan order kept
    assert [p for p in plan if p in rest] == rest
    if order == ORDER_BAD_FIRST:
        assert all(p.copy == COPY_BAD for p in first)
        assert {p.event.event_id for p in rest if p.copy is None} == {
            p.event.event_id for p in plan if p.copy is None}
    else:
        assert all(p.copy is None and p.event.event_id in paired for p in first)
        assert {p.event.event_id for p in rest if p.copy == COPY_BAD} == paired
    assert {p.event.event_id for p in first} == paired


def test_two_phase_refuses_a_plan_without_copies_or_an_unknown_order() -> None:
    with pytest.raises(ValueError, match="needs bad copies"):
        two_phase(_plan(fraction=0.0), ORDER_BAD_FIRST)
    with pytest.raises(ValueError, match="bad_copy_order"):
        two_phase(_plan(), "sideways")


def _run_gated(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, answer: bool,
               **kw: object) -> tuple[int, Any, list[dict[str, Any]], list[int]]:
    from simulator.main import run

    monkeypatch.setattr("simulator.main.EventProducer", _CopyProducer)
    _CopyProducer.fail_copies = False
    calls: list[dict[str, Any]] = []
    sent_at_gate: list[int] = []

    def gate(info: dict[str, Any]) -> bool:
        calls.append(info)
        assert _CopyProducer.last is not None
        sent_at_gate.append(len(_CopyProducer.last.sent))
        return answer

    cfg = _cfg(manifest_dir=str(tmp_path), num_matches=3, **kw)
    code = run(cfg, clock=lambda: NOW, gate=gate)
    return code, _CopyProducer.last, calls, sent_at_gate


@pytest.mark.parametrize("order", [ORDER_BAD_FIRST, ORDER_VALID_FIRST])
def test_a_gated_run_sends_phase_one_then_waits_then_the_rest(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Path, order: str) -> None:
    from simulator.main import run

    code, fake, calls, at_gate = _run_gated(monkeypatch, tmp_path / "two", True,
                                            bad_copy_fraction=0.5, bad_copy_order=order)
    assert code == 0 and len(calls) == 1
    first, rest = two_phase(_plan(order=order), order)
    assert calls[0] == {"messages": len(first), "unacked": 0,
                        "event_ids": sorted({p.event.event_id for p in first})}
    assert at_gate == [len(first)] and len(fake.sent) == len(first) + len(rest)
    head = fake.sent[:len(first)]
    if order == ORDER_BAD_FIRST:
        assert all(c == COPY_BAD for _, _, c in head)
    else:
        assert all(c is None for _, _, c in head)
    # The manifest is the one a one-phase run of the same seed writes (only the order moved).
    monkeypatch.setattr("simulator.main.EventProducer", _CopyProducer)
    assert run(_cfg(manifest_dir=str(tmp_path / "one"), num_matches=3, bad_copy_fraction=0.5,
                    bad_copy_order=order), clock=lambda: NOW) == 0
    (two_path,) = (tmp_path / "two").glob("run_*.json")
    (one_path,) = (tmp_path / "one").glob("run_*.json")
    two, one = json.loads(two_path.read_text()), json.loads(one_path.read_text())
    for k in ("totals", "matches", "bad_copies", "config", "manifest_version"):
        if k == "bad_copies":            # same entries; offsets follow the new send order
            strip = [{x: v for x, v in c.items() if x not in ("kafka_offset",)}
                     for c in two[k]["copies"]]
            assert strip == [{x: v for x, v in c.items() if x != "kafka_offset"}
                             for c in one[k]["copies"]]
        elif k == "matches":
            assert {m: {x: v for x, v in d.items() if x != "kafka_offsets"}
                    for m, d in two[k].items()} == {
                m: {x: v for x, v in d.items() if x != "kafka_offsets"}
                for m, d in one[k].items()}
        elif k == "config":                                       # only the folder differs
            assert {**two[k], "manifest_dir": "x"} == {**one[k], "manifest_dir": "x"}
        else:
            assert two[k] == one[k], k


def test_a_gate_that_says_no_stops_after_phase_one(monkeypatch: pytest.MonkeyPatch,
                                                  tmp_path: Path) -> None:
    code, fake, calls, _ = _run_gated(monkeypatch, tmp_path, False, bad_copy_fraction=0.5)
    first, _ = two_phase(_plan(), ORDER_BAD_FIRST)
    assert code == 130 and len(calls) == 1 and len(fake.sent) == len(first)
    (path,) = tmp_path.glob("run_*.json")            # written, marked interrupted
    assert json.loads(path.read_text())["interrupted"] is True


@pytest.mark.parametrize("kw", [{"bad_copy_fraction": 0.0},
                                {"bad_copy_fraction": 0.5, "pace": PACE_REALTIME}])
def test_a_gated_run_refuses_without_copies_or_in_realtime(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Path, kw: dict[str, Any]) -> None:
    code, fake, calls, _ = _run_gated(monkeypatch, tmp_path, True, **kw)
    assert (code, fake.sent, calls, list(tmp_path.glob("run_*.json"))) == (2, [], [], [])


def test_the_cli_flag_is_not_a_config_override_and_refuses_dry_run() -> None:
    assert sim_main(["--config", CONFIG, "--two-phase", "--dry-run"]) == 2


def test_the_stdin_gate_prints_phase1_and_reads_go(monkeypatch: pytest.MonkeyPatch) -> None:
    for line, want in (("go\n", True), ("stop\n", False), ("", False)):
        out = io.StringIO()
        monkeypatch.setattr(sys, "stdout", out)
        monkeypatch.setattr(sys, "stdin", io.StringIO(line))
        assert stdin_gate({"messages": 2, "event_ids": ["a"], "unacked": 0}) is want
        assert parse_phase1(out.getvalue().strip()) == {"messages": 2, "event_ids": ["a"],
                                                        "unacked": 0}


# --- 3. e2e.gated_send, with a real child process instead of the simulator container ----------

def _child(tmp_path: Path, seed: int, *, unacked: int = 0, exit_code: int = 0,
           phase1: bool = True) -> list[str]:
    script = f"""
import shutil, sys
print("starting", flush=True)
if {phase1!r}:
    print('PHASE1 {{"messages": 3, "event_ids": ["a", "b"], "unacked": {unacked}}}', flush=True)
    answer = sys.stdin.readline().strip()
    print("answer", answer, flush=True)
    if answer == "go":
        shutil.copy({str(FIXTURE)!r}, {str(tmp_path)!r} + "/run_x_seed{seed}.json")
sys.exit({exit_code})
"""
    return [sys.executable, "-c", script]


def test_gated_send_drives_the_handshake_and_loads_the_manifest(tmp_path: Path) -> None:
    seed = 1797795654724
    gs = GatedSend("cfg", seed, [], tmp_path, cmd=_child(tmp_path, seed))
    info = gs.wait_phase1(timeout=30)
    assert info == {"messages": 3, "event_ids": ["a", "b"], "unacked": 0}
    gs.release()
    m = gs.finish(timeout=30)
    assert m.seed == seed and "answer go" in gs.lines
    gs.kill()                                          # a no-op once it has ended
    with pytest.raises(GatedSendError, match="already answered"):
        gs.release()


def test_gated_send_refuses_unacked_messages_and_early_exits(tmp_path: Path) -> None:
    gs = GatedSend("cfg", 1, [], tmp_path, cmd=_child(tmp_path, 1, unacked=2))
    with pytest.raises(GatedSendError, match="not acknowledged"):
        gs.wait_phase1(timeout=30)
    gs.kill()
    assert "answer stop" in gs.lines
    gs = GatedSend("cfg", 2, [], tmp_path, cmd=_child(tmp_path, 2, phase1=False, exit_code=3))
    with pytest.raises(GatedSendError, match="before its PHASE1 line"):
        gs.wait_phase1(timeout=30)
    gs = GatedSend("cfg", 3, [], tmp_path, cmd=_child(tmp_path, 3, exit_code=1))
    gs.wait_phase1(timeout=30)
    gs.release()
    with pytest.raises(GatedSendError, match="exited 1"):
        gs.finish(timeout=30)


def test_parse_phase1_ignores_other_lines_and_refuses_a_broken_one() -> None:
    assert parse_phase1(" Container valkyrie-simulator-run-1 Created") is None
    with pytest.raises(GatedSendError, match="malformed"):
        parse_phase1('PHASE1 {"messages": 1}')


def test_gated_send_runs_the_simulator_container_with_two_phase() -> None:
    from e2e.gated_send import simulator_cmd

    cmd = simulator_cmd("c.yaml", 7, ["--bad-copy-order", "valid_first"])
    assert cmd[:8] == ["docker", "compose", "--profile", "sim", "run", "--rm", "-T",
                       "simulator"]
    assert cmd[-1] == "--two-phase" and "--no-deps" not in cmd


# --- 4. the after_resolutions fault point ---------------------------------------------------------

ON = {"VALKYRIE_FAULTS_ENABLED": "1", "VALKYRIE_FAULT_POINT": "after_resolutions",
      "VALKYRIE_FAULT_TAG": "t1"}


def test_after_resolutions_is_a_silver_point_between_silver_and_control() -> None:
    pts = faults.SILVER_POINTS
    assert pts.index("after_silver") + 1 == pts.index("after_resolutions") \
        == pts.index("after_control") - 1
    assert pts == fc.SILVER_POINTS
    assert fc.DOWN_EXPECT["after_resolutions"] == (True, True, False)
    assert fc.PAIR_POINTS == ("after_silver", "after_resolutions")


def test_after_resolutions_needs_resolutions_and_records_them(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    real_fire = faults.fire
    calls: list[tuple[Any, ...]] = []
    monkeypatch.setattr(faults, "fire", lambda *a, **k: calls.append((*a, k)))
    faults.configure({**ON, "VALKYRIE_FAULT_DIR": str(tmp_path)})
    try:
        faults.hit("after_resolutions", 4, 5, 5)                 # none written
        faults.hit("after_resolutions", 4, 0, 5, resolutions=3)  # no late rows
        faults.hit("after_silver", 4, 5, 5, resolutions=3)       # another point
        assert calls == []
        faults.hit("after_resolutions", 4, 5, 6, resolutions=3)
        assert [(c[1], c[2], c[3], c[4]) for c in calls] == [
            (4, 5, 6, {"dlq_rows": None, "resolutions": 3})]
    finally:
        faults.configure({})
    cfg = faults.FaultConfig("after_resolutions", tmp_path / "m", hold_s=0.0)
    real_fire(cfg, 2, 1, 1, killer=lambda: None, resolutions=7)
    assert json.loads(cfg.marker.read_text())["resolutions"] == 7


def test_fired_problems_wants_resolutions_in_the_marker() -> None:
    marker = {"point": "after_resolutions", "batch_id": 9, "late_rows": 2, "ontime_rows": 3}
    logs = [json.dumps({"msg": "FAULT INJECTION ACTIVE"}),
            json.dumps({"msg": "FAULT REACHED point=after_resolutions batch=9",
                        "point": "after_resolutions", "batch_id": 9})]
    p = fc.fired_problems("after_resolutions", marker, logs, 137, False)
    assert any("wrote no resolutions" in x for x in p)
    assert fc.fired_problems("after_resolutions", {**marker, "resolutions": 2}, logs, 137,
                             False) == []


def test_the_control_row_after_resolutions_is_the_reruns_like_after_silver() -> None:
    row = {"late_rows": 4, "ontime_rows": 5, "in_initial_snapshot": False,
           "late_dup_of_silver": 0, "dup_of_late": 0, "keyless_rows": 0, "rejected_rows": 0,
           "rejected_dup_of_accepted": 0, "dup_of_dlq": 0, "late_dup_of_dlq": 0,
           "reject_counts": {}, "late_inserted_this_attempt": 0, "inserted_this_attempt": 0,
           "dlq_keyless_inserted_this_attempt": 0, "dlq_keyless_already_present": 0,
           "dlq_keyed_inserted_this_attempt": 0, "dlq_keyed_already_present": 0}
    assert fc.control_row_problems("after_resolutions", row, 4, 2, 3, None) == []
    assert fc.guard_problems("after_resolutions", 9, {
        "mode": "resume", "control_txn": 8, "checkpoint_committed": 8,
        "checkpoint_planned": 9}, {"mode": "resume"}) == []


def _res(eid: str, batch: int = 9, **kw: Any) -> dict[str, Any]:
    r = {"dlq_key": f"id:{eid}", "event_id": eid, "resolved_by": "valid_copy",
         "resolved_to": "late", "replay_id": None, "resolved_query_id": "q",
         "resolved_batch_id": batch}
    r.update(kw)
    return r


def test_resolution_problems_wants_exactly_one_valid_copy_row_per_id() -> None:
    rows = [_res("a"), _res("b"), _res("z", batch=3)]
    assert fc.resolution_problems(9, "q", rows, {"a", "b"}) == []
    assert fc.resolution_problems(8, "q", rows, set()) == []
    assert "missing ['b']" in fc.resolution_problems(9, "q", rows[:1], {"a", "b"})[0]
    assert "resolved twice" in " ".join(fc.resolution_problems(9, "q", [*rows, _res("a")],
                                                               {"a", "b"}))
    bad = fc.resolution_problems(9, "q", [_res("a", resolved_to="silver"), _res("b")],
                                 {"a", "b"})
    assert len(bad) == 1 and "valid_copy" in bad[0]


def test_pair_is_refused_with_other_points(capsys: pytest.CaptureFixture[str]) -> None:
    from e2e import smoke_faults as sf

    with pytest.raises(SystemExit) as exc:
        sf.main(["--point", "after_late", "--pair"])
    assert exc.value.code == 2 and "--pair works with" in capsys.readouterr().err
    assert "after_resolutions" in sf.parse_points("after_resolutions,inside_bronze")
    assert "after_resolutions" not in sf.parse_points("all")
    assert "after_resolutions" not in sf.parse_points("phase3-batch")


# --- 5. R15 (pure) -----------------------------------------------------------------------------

def _acc(table: str = "silver", batch: int = 9, origin: str | None = None
         ) -> list[tuple[str, str | None, int | None, str | None]]:
    return [(table, "q", batch, origin)]


def _r15(copies: list[tuple[str, bool]], res: list[dict[str, Any]],
         accepted: dict[str, Any] | None = None, keys: set[str] | None = None,
         run_ids: list[str] | None = None) -> dict[str, Any]:
    acc = accepted if accepted is not None else {"a": _acc(), "b": _acc(batch=7),
                                                 "c": _acc()}
    out = od.r15_check(copies, run_ids or ["a", "b", "c"], acc,
                       keys if keys is not None else {"id:a"}, res)
    out.update(checkable=True, run_has_bad_copies=bool(copies))
    return out


def test_r15_passes_a_bad_first_and_a_valid_first_copy() -> None:
    r = _r15([("a", True), ("b", False)], [_res("a", resolved_to="silver")])
    assert (r["violations"], r["bad_first"], r["valid_first"], r["resolved"],
            r["lake_valid_copy_resolutions"]) == (0, 1, 1, {"silver": 1, "late": 0}, 1)
    assert od.r15_verdict(r) == ("PASS", [])


@pytest.mark.parametrize("res,acc,keys,needle", [
    ([], None, None, "0 resolutions, want exactly 1"),
    ([_res("a", resolved_to="silver"), _res("a", resolved_to="silver")], None, None,
     "2 resolutions"),
    ([_res("a")], None, None, "resolved_to late, row in silver"),
    ([_res("a", resolved_to="silver", resolved_batch_id=8)], None, None, "resolved by batch"),
    ([_res("a", resolved_to="silver", resolved_by="replay", replay_id="rp")], None, None,
     "resolved by replay"),
    ([_res("a", resolved_to="silver")], {"a": [], "b": _acc()}, None, "in 0 rows"),
    ([_res("a", resolved_to="silver")], None, set(), "no DLQ entry"),
    ([_res("a", resolved_to="silver"), _res("b", resolved_to="silver", resolved_batch_id=7)],
     None, {"id:a", "id:b"}, "id:b (valid_first): 1 resolutions"),
    ([_res("a", resolved_to="silver"), _res("c", resolved_to="silver")], None,
     {"id:a", "id:c"}, "does not list as bad_first"),
])
def test_r15_fails_each_broken_case(res: list[dict[str, Any]], acc: dict[str, Any] | None,
                                    keys: set[str] | None, needle: str) -> None:
    r = _r15([("a", True), ("b", False)], res, acc, keys)
    v, notes = od.r15_verdict(r)
    assert v == "FAIL" and needle in " ".join(notes), notes


def test_r15_lake_wide_checks_every_valid_copy_resolution() -> None:
    other = _res("x", resolved_to="silver")
    acc = {"a": _acc(), "x": _acc(origin="replay")}
    r = _r15([("a", True)], [_res("a", resolved_to="silver"), other], acc, {"id:a", "id:x"},
             run_ids=["a"])
    assert (r["run_violations"], r["lake_violations"]) == (0, 1)
    assert "origin replay" in r["examples"][0]
    r = _r15([("a", True)], [_res("a", resolved_to="silver"), other],
             {"a": _acc(), "x": _acc()}, {"id:a"}, run_ids=["a"])
    assert r["lake_violations"] == 1 and "without its keyed DLQ row" in r["examples"][0]
    r = _r15([("a", True)], [_res("a", resolved_to="silver"), _res("x", dlq_key="off:t/0/1",
                                                                      resolved_to="silver")],
             {"a": _acc(), "x": _acc()}, {"id:a", "off:t/0/1"}, run_ids=["a"])
    assert r["lake_violations"] == 1 and "valid_copy resolution for event x" in r["examples"][0]


def test_r15_a_replay_brought_the_valid_copy() -> None:
    """Phase 5 (D5.4): the good copy's schema number was unknown, a replay healed it."""
    res = _res("x", resolved_to="silver", replay_id="rp", resolved_query_id=None,
               resolved_batch_id=None)

    def lake(res: dict[str, Any], origin: str | None, table: str = "silver") -> int:
        r = _r15([("a", True)], [_res("a", resolved_to="silver"), res],
                 {"a": _acc(), "x": _acc(table=table, origin=origin)}, {"id:a", "id:x"},
                 run_ids=["a"])
        return int(r["lake_violations"])
    assert lake(res, "replay") == 0
    assert (lake(res, None), lake(res, "replay", "late")) == (1, 1)
    assert lake({**res, "resolved_batch_id": 9}, "replay") == 1


def test_r15_is_not_checkable_without_bad_copies_unless_the_lake_fails() -> None:
    r = _r15([], [_res("x", resolved_to="silver")], {"x": _acc()}, {"id:x"}, run_ids=["a"])
    v, _ = od.r15_verdict(r)
    assert v.startswith("not checkable: the run has no bad copies (lake-wide: 1 ")
    r = _r15([], [_res("x", resolved_to="late")], {"x": _acc()}, {"id:x"}, run_ids=["a"])
    assert od.r15_verdict(r)[0] == "FAIL"
    assert od.r15_verdict({"checkable": False, "reason": "no table"})[0] == \
        "not checkable: no table"


# --- 6. smoke-validcopy's own checks --------------------------------------------------------------

def _row(eid: str, batch: int, q: str = "q") -> dict[str, Any]:
    return {"event_id": eid, "silver_query_id": q, "silver_batch_id": batch, "origin": None}


def _dlq(eid: str, batch: int, q: str = "q") -> dict[str, Any]:
    return {"dlq_key": f"id:{eid}", "key_kind": "event_id", "silver_query_id": q,
            "silver_batch_id": batch}


def _ctl(batch: int, rdup: int = 0) -> dict[str, Any]:
    return {"silver_query_id": "q", "batch_id": batch, "rejected_dup_of_accepted": rdup,
            "dup_of_dlq": 0, "late_dup_of_dlq": 0}


def test_phase1_problems_wants_every_first_message_decided_by_b1() -> None:
    acc = sv.accepted_by_id([_row("a", 4)], [_row("b", 6)], ["a", "b"])
    assert sv.phase1_problems("valid_first", ["a"], "q", 5, [], acc) == []
    assert "batch 6 > 5" in sv.phase1_problems("valid_first", ["a", "b"], "q", 5, [], acc)[0]
    assert sv.phase1_problems("bad_first", ["a"], "q", 5, [_dlq("a", 5)], {}) == []
    assert "no DLQ row" in sv.phase1_problems("bad_first", ["a"], "q", 5, [], {})[0]
    assert "want (q, <= 5)" in sv.phase1_problems("bad_first", ["a"], "q", 5,
                                                  [_dlq("a", 6)], {})[0]


def test_run_problems_bad_first() -> None:
    acc = sv.accepted_by_id([_row("a", 7)], [], ["a"])
    res = [_res("a", batch=7, resolved_to="silver")]
    p, facts = sv.run_problems("bad_first", ["a"], "q", 5, [_ctl(5), _ctl(6), _ctl(7)],
                               [_dlq("a", 5)], acc, res)
    assert p == [] and facts["resolved"] == {"silver": 1, "late": 0}
    assert facts["batches_after_b1"] == [6, 7]
    p, _ = sv.run_problems("bad_first", ["a"], "q", 5, [_ctl(7)], [_dlq("a", 5)], acc, [])
    assert p == ["id:a: 0 resolutions, want 1"]
    p, _ = sv.run_problems("bad_first", ["a"], "q", 5, [_ctl(7)], [_dlq("a", 5)],
                           sv.accepted_by_id([_row("a", 5)], [], ["a"]), res)
    assert any("want (q, > 5)" in x for x in p)


def test_run_problems_valid_first() -> None:
    acc = sv.accepted_by_id([_row("a", 4), _row("b", 5)], [], ["a", "b"])
    p, facts = sv.run_problems("valid_first", ["a", "b"], "q", 5, [_ctl(5, 9), _ctl(6, 2)],
                               [], acc, [])
    assert p == [] and facts["rejected_dup_of_accepted_after_b1"] == 2
    p, _ = sv.run_problems("valid_first", ["a", "b"], "q", 5, [_ctl(6, 1)], [_dlq("a", 6)],
                           acc, [_res("b", batch=5, resolved_to="silver")])
    assert len(p) == 3 and "rejected_dup_of_accepted" in p[0]


def test_verify_problems_wants_every_must_pass_rule() -> None:
    dl = {"verdicts": {"R8": "PASS", "R9": "PASS", "R10a": "PASS", "R10b": "PASS",
                       "R10c": "PASS", "R14": "PASS", "R15": "PASS"}}
    rep = {"result": "PASS", "duplicate_kafka_offsets": 0, "null_kafka_offset_rows": 0,
           "run_rows": 4, "messages_delivered": 4, "silver": {"result": "PASS", "dlq": dl}}
    assert sv.verify_problems("V1", rep) == []
    dl["verdicts"]["R15"] = "not checkable: x"
    assert sv.verify_problems("V1", rep) == ["V1: R15 'not checkable: x', want PASS"]


def test_the_summary_carries_r15() -> None:
    r15 = {"checkable": True, "bad_first": 2, "valid_first": 0, "violations": 0,
           "resolved": {"silver": 2, "late": 0}, "lake_valid_copy_resolutions": 5}
    rep = {"result": "PASS", "silver": {"dlq": {"verdicts": {"R15": "PASS"}, "r15": r15}}}
    s = summarize_verify(rep)
    assert s["silver"]["dlq"]["r15"]["resolved"] == {"silver": 2, "late": 0}
    assert rule_verdicts(rep)["R15"] == "PASS"


# --- 7. the job's write order (pinned from the source; the Spark tests run it) -------------------

def _calls_in(func: str) -> list[str]:
    tree = ast.parse((ROOT / "streaming/silver.py").read_text(encoding="utf-8"))
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == func)
    out = []
    for node in ast.walk(fn):
        if isinstance(node, ast.Call):
            f = node.func
            name = f.attr if isinstance(f, ast.Attribute) else getattr(f, "id", "")
            if name == "hit" and node.args and isinstance(node.args[0], ast.Constant):
                name = f"hit:{node.args[0].value}"
            out.append((node.lineno, node.col_offset, name))
    return [n for _, _, n in sorted(out)]


def test_process_batch_writes_resolutions_after_silver_and_before_the_cut() -> None:
    order = [n for n in _calls_in("process_batch") if n in {
        "write_dlq", "write_late", "write_silver", "write_resolutions", "read_cut",
        "write_control_row"} or n.startswith("hit:")]
    assert order == ["hit:after_read", "write_dlq", "hit:after_dlq", "write_late",
                     "hit:after_late", "write_silver", "hit:after_silver", "write_resolutions",
                     "hit:after_resolutions", "read_cut", "write_control_row",
                     "hit:after_control"]


def _code_of(func: str) -> str:
    """A silver.py function's code, without its docstring."""
    tree = ast.parse((ROOT / "streaming/silver.py").read_text(encoding="utf-8"))
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == func)
    if ast.get_docstring(fn) is not None:
        fn.body = fn.body[1:]
    return ast.unparse(fn)


def test_the_resolution_step_reads_batch_rows_by_query_batch_and_stream_origin() -> None:
    body = _code_of("_batch_rows")
    for needle in ("F.col('silver_query_id') == F.lit(plan.query_id)",
                   "F.col('silver_batch_id') == F.lit(plan.batch_id)",
                   "F.col('origin').isNull()"):
        assert needle in body
    # Never from what this attempt inserted: no insert count or result feeds the lookup.
    before_insert, _, _ = _code_of("write_resolutions").partition(
        "inserted = dlq.insert_if_absent")
    assert "inserted" not in body and "inserted" not in before_insert


def test_nothing_in_the_stream_counts_a_stranded_copy_any_more() -> None:
    src = (ROOT / "streaming/silver.py").read_text(encoding="utf-8")
    assert "_in_dlq" not in src and "read_d_open" not in src
    assert '"dup_of_dlq": 0,' in src and '"late_dup_of_dlq": 0,' in src


def test_the_fixture_used_by_the_handshake_test_loads(tmp_path: Path) -> None:
    from common.manifest_reader import load_manifest

    shutil.copy(FIXTURE, tmp_path / "m.json")
    assert load_manifest(tmp_path / "m.json").seed == 1797795654724


# --- 8. smoke-validcopy's main: the order of the runs, the SUMMARY, the exit codes ---------

def _stub_main(monkeypatch: pytest.MonkeyPatch, problems: list[str],
               crash: bool = False) -> list[tuple[str, str, int]]:
    calls: list[tuple[str, str, int]] = []
    monkeypatch.setattr(sv, "ensure_services", lambda start_spark: None)

    def send(name: str, order: str, seed: int, args: Any, out: dict[str, Any]) -> str:
        if crash:
            raise KeyError("boom")
        calls.append((name, order, seed))
        out.update(query_id="q", b1=5)
        return f"manifest-{name}"

    def judge(name: str, order: str, m: Any, out: dict[str, Any]) -> list[str]:
        out["checks"] = {"resolved": {"silver": 2, "late": 0},
                         "rejected_dup_of_accepted_after_b1": 3}
        return [p for p in problems if p.startswith(name)]

    monkeypatch.setattr(sv, "send_two_phases", send)
    monkeypatch.setattr(sv, "judge_run", judge)
    return calls


def _summary(capsys: pytest.CaptureFixture[str]) -> dict[str, Any]:
    line = next(x for x in capsys.readouterr().out.splitlines() if x.startswith("SUMMARY "))
    out: dict[str, Any] = json.loads(line[len("SUMMARY "):])
    return out


def test_main_runs_bad_first_then_valid_first_and_passes(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    calls = _stub_main(monkeypatch, [])
    assert sv.main(["--seed", "100"]) == 0
    assert calls == [("V1", "bad_first", 100), ("V2", "valid_first", 101)]
    s = _summary(capsys)
    assert (s["result"], s["exit_code"], s["V1"]["order"], s["V2"]["seed"]) == (
        "PASS", 0, "bad_first", 101)


def test_main_fails_with_exit_1_on_a_check(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    _stub_main(monkeypatch, ["V2: R15 'FAIL', want PASS"])
    assert sv.main(["--seed", "7"]) == 1
    s = _summary(capsys)
    assert s["result"] == "FAIL" and "V2: R15" in s["error"]


def test_main_reports_a_crash_in_the_summary(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    _stub_main(monkeypatch, [], crash=True)
    assert sv.main(["--seed", "7"]) == 1
    s = _summary(capsys)
    assert s["result"] == "FAIL" and s["error"].startswith("crash: KeyError")
