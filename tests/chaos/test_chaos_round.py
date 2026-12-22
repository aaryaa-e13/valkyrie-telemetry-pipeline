"""Whole chaos rounds through e2e.chaos.play, with a fake job, clock, Kafka and lake.

The fake job logs its start-up, moves everything that was sent into the lake once it has run
for 55 s, and is stopped like a container. Each test plants one thing and checks that the round
halts there, or FAILs in the judging, and that the job is never started again after a halt."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from common.manifest_reader import BadCopies, BadCopyEntry, Manifest, OffsetRange
from e2e import chaos, chaos_judge
from e2e import chaos_plan as plan
from e2e.orchestrator import EXIT_PASS, EXIT_SETUP, EXIT_VERIFY, Abort
from e2e.smoke_stop import Snapshot

QUERY = {"bronze": 30.0, "silver": 35.0}            # "query started", seconds after a start
CATCH_UP_S = 55.0
RULES = {"result": "PASS", **{r: "PASS" for r in chaos_judge.MUST_PASS},
         "R4": "PASS", "R5": "PASS", "R11": "PASS", "R15": "PASS"}


class FakeSend:
    """The long run: `n` messages, evenly over `lasts_s`."""

    def __init__(self, ops: FakeOps, seed: int, n: int, lasts_s: float) -> None:
        self.ops, self.seed, self.n = ops, seed, n
        self.began, self.lasts, self.sent = ops.t, lasts_s, 0
        ops.long = self

    def trickle(self) -> None:
        due = min(self.n, int(self.n * (self.ops.t - self.began) / self.lasts))
        for i in range(self.sent, due):
            self.ops.kafka.append((len(self.ops.kafka), f"{self.seed}-{i}"))
        self.sent = max(self.sent, due)

    def running(self) -> bool:
        return self.ops.t < self.began + self.lasts

    def finish(self) -> Manifest:
        while self.running():
            self.ops.sleep(5.0)
        self.trickle()
        return self.ops.manifest(self.seed, self.n, 0)


class FakeGated:
    """The pair run: its bad copies at once, its valid copies on `release`."""

    def __init__(self, ops: FakeOps, seed: int) -> None:
        self.ops, self.seed, self.killed = ops, seed, False
        self.released = False

    def wait_phase1(self) -> dict[str, Any]:
        ids = [f"{self.seed}-{i}" for i in range(4)]
        self.first = len(self.ops.kafka)
        self.ops.kafka += [(self.first + i, "") for i in range(4)]      # "": a bad copy
        self.ops.pending_dlq = list(ids)
        return {"messages": 4, "event_ids": ids}

    def release(self) -> None:
        assert not self.ops.up, "the valid copies must be sent while the job is down"
        self.released = True

    def finish(self) -> Manifest:
        assert self.released
        self.ops.deliver(self.seed, 4)
        m = self.ops.manifest(self.seed, 4, self.first, messages=8)
        copies = {e: BadCopyEntry(e, "m", "kill", "field", "x", "bad", "bad_first", 0,
                                  self.first + i) for i, (_, e) in enumerate(m.event_pairs)}
        self.ops.pair_manifest = replace(
            m, bad_copies=BadCopies(1.0, "bad_first", 4, 4, {"bad": 4}, copies, None))
        return self.ops.pair_manifest

    def kill(self) -> None:
        self.killed = True


class FakeOps:
    def __init__(self, **plant: Any) -> None:
        self.plant = plant
        self.t, self.up, self.starts, self.started = 1_000_000.0, False, 0, 0.0
        self.exit, self.oom, self.log = 0, False, []
        self.kafka: list[tuple[int, str]] = []        # (offset, event_id)
        self.done = 0                                 # messages the lake holds
        self.batch, self.in_flight = 7, False
        self.lost: set[str] = set()
        self.pending_dlq: list[str] = []
        self.dlq: list[str] = []
        self.rows: dict[str, int] = {}                # event_id -> the batch it came from
        self.gated: FakeGated | None = None
        self.sent_while_up: list[str] = []
        self.long: FakeSend | None = None
        self.pair_manifest: Manifest | None = None

    # clock and container
    def now(self) -> float:
        return self.t

    def sleep(self, s: float) -> None:
        self.t += s
        self.work()

    def line(self, at: float, msg: str, **kw: Any) -> None:
        ts = datetime.fromtimestamp(self.started + at, UTC).isoformat()
        self.log.append((self.started + at, json.dumps({"ts": ts, "msg": msg, **kw})))

    def preflight(self) -> dict[str, Any]:
        if self.plant.get("not_idle"):
            raise Abort(EXIT_SETUP, "the lake is not idle")
        return {}

    def start(self) -> float:
        assert not self.up
        self.starts += 1
        self.t += 1.0
        self.up, self.started, self.log, self.exit, self.oom = True, self.t, [], 0, False
        self.line(9.0, "start-up step done", step="lease check")
        if self.plant.get("refuse_start") == self.starts:
            self.line(20.0, "start-up refused", reason="planted")
            self.dies_at = self.started + 21.0
        elif self.plant.get("dies_in_start") == self.starts:
            self.dies_at = self.started + 38.0
        else:
            self.dies_at = float("inf")
        for q, at in QUERY.items():
            if self.started + at < self.dies_at:
                self.line(at, "query started", name=q)
        return self.started

    def work(self) -> None:
        if self.long is not None:
            self.long.trickle()
        if self.up and self.t >= self.dies_at:
            self.up, self.exit = False, 1
        if not self.up:
            return
        ran = self.t - self.started
        waiting = self.done < len(self.kafka) or bool(self.pending_dlq)
        self.in_flight = self.in_flight or (waiting and ran > QUERY["silver"])
        if self.in_flight and ran > CATCH_UP_S:
            self.batch += 1
            for _, e in self.kafka[self.done:]:
                if e:
                    self.rows[e] = self.batch
            self.done = len(self.kafka)
            self.dlq += self.pending_dlq
            self.pending_dlq, self.in_flight = [], False

    def fault_env(self) -> list[str]:
        return []

    def state(self) -> dict[str, Any]:
        self.work()
        return {"Running": self.up, "ExitCode": self.exit, "OOMKilled": self.oom,
                "FinishedAt": datetime.fromtimestamp(self.t, UTC).isoformat()}

    def signal(self, signal: str) -> None:
        self.work()
        if not self.up:
            return
        self.up, self.exit = False, 137 if signal == plan.KILL else 0
        if self.plant.get("oom_at_start") == self.starts:
            self.oom = True
        if signal == plan.TERM:
            self.line(self.t - self.started, "stop requested", signal="SIGTERM", during="running")

    def logs(self, since: float) -> list[str]:
        return [x for at, x in self.log if at <= self.t]

    def memory(self) -> Any:
        class M:
            def result(self, oom: bool) -> dict[str, Any]:
                return {"over_thresholds": []}
        return M()

    # Kafka and the lake
    def deliver(self, seed: int, n: int) -> Manifest:
        if self.up:
            self.sent_while_up.append(str(seed))
        first = len(self.kafka)
        self.kafka += [(first + i, f"{seed}-{i}") for i in range(n)]
        self.work()
        return self.manifest(seed, n, first)

    def manifest(self, seed: int, n: int, first: int, messages: int | None = None) -> Manifest:
        messages = messages or n
        return Manifest(Path(f"manifests/run_x_seed{seed}.json"), 5, f"r{seed}", seed, "t", n,
                        tuple(("m", f"{seed}-{i}") for i in range(n)),
                        {0: OffsetRange(first, first + messages - 1, messages)},
                        messages_delivered=messages)

    def snapshot(self) -> Snapshot:
        p = self.batch + 1 if self.in_flight else self.batch
        return Snapshot({"query_id": "q", "P": p, "C": self.batch, "T": self.batch,
                         "txn_known": True},
                        {"query_id": "b", "planned": 3, "committed": 3},
                        {"silver": self.batch, "late": 1, "dlq": 1, "resolutions": 1})

    def cut(self, query_id: str, batch: int) -> dict[str, int | None]:
        return {"silver": batch, "late": 1, "dlq": 1, "resolutions": 1}

    def not_at_rest(self) -> list[str]:
        self.work()
        busy = self.done < len(self.kafka) or self.pending_dlq or self.plant.get("never_rests")
        return ["bronze is behind Kafka"] if busy else []

    def background_send(self, config: str, seed: int, extra: Any) -> FakeSend:
        self.background = (config, seed, tuple(extra))
        return FakeSend(self, seed, 30, self.plant.get("long_run_s", 500.0))

    def send(self, label: str, config: str, seed: int) -> Manifest:
        return self.deliver(seed, 5)

    def gated_send(self, seed: int) -> FakeGated:
        self.gated = FakeGated(self, seed)
        return self.gated

    def lake_rows(self) -> list[tuple[str, int]]:
        rows = [(e, b) for e, b in self.rows.items() if not e.endswith(self.plant.get("lose", "?"))]
        return rows + [r for r in rows if r[0].endswith(self.plant.get("double", "?"))]

    def pair_tables(self) -> dict[str, list[dict[str, Any]]]:
        silver = [{"event_id": e, "silver_query_id": "q", "silver_batch_id": b, "origin": None}
                  for e, b in self.lake_rows()]
        return {
            "silver": silver, "late": [],
            "dlq": [{"dlq_key": f"id:{e}", "key_kind": "event_id", "silver_query_id": "q",
                     "silver_batch_id": 8} for e in self.dlq],
            "control": [{"silver_query_id": "q", "batch_id": n, "rejected_dup_of_accepted": 0,
                         "dup_of_dlq": 0, "late_dup_of_dlq": 0} for n in range(self.batch + 1)],
            "resolutions": [{"dlq_key": f"id:{r['event_id']}", "event_id": r["event_id"],
                             "resolved_by": "valid_copy", "resolved_to": "silver",
                             "replay_id": None, "resolved_query_id": "q",
                             "resolved_batch_id": r["silver_batch_id"]}
                            for r in silver if r["event_id"] in self.dlq
                            and not self.plant.get("no_resolutions")]}

    def tables(self) -> chaos_judge.Tables:
        return chaos_judge.Tables(
            bronze=[(0, o) for o, _ in self.kafka], silver=[e for e, _ in self.lake_rows()],
            late=[], open_dlq=[], control=[("q", n) for n in range(self.batch + 1)])

    def lake_state(self) -> dict[str, Any]:
        return {}

    def verify(self, m: Manifest) -> tuple[int, dict[str, Any]]:
        bad = self.plant.get("rules") or {}
        return (1 if bad else 0), {"rules": {**RULES, **bad}}

    def gold(self, m: Manifest) -> tuple[list[str], dict[str, Any]]:
        self.gold_on = m.seed
        return ([self.plant["gold"]] if self.plant.get("gold") else []), {}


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
    else:
        assert names == ["long run", "smoke-config run 1"]
        assert ops.starts == 11 and ops.gold_on == seeds[1]
        assert ops.background == (plan.CHAOS_CONFIG, seeds[0],
                                  plan.BACKFILL_ARGS if n == 4 else ())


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
