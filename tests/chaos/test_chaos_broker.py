"""The broker round (e2e/chaos_broker.py, D4.8) with a fake broker: a stop counts only if it
is proven, a loss is pinned on the side that lost it, and any end of the job except "exit 1
because of a broker stop" halts the round."""

from __future__ import annotations

import json
import os
import re
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from common.manifest_reader import Manifest
from e2e import chaos, chaos_broker
from e2e import chaos_judge as judge
from e2e import chaos_plan as plan
from e2e import smoke_stop as ss
from e2e.docker_ops import CommandError
from e2e.orchestrator import EXIT_PASS, EXIT_VERIFY
from streaming.start_guard import CheckpointState
from tests.chaos_fakes import QUERY, FakeOps, FakeSend, docker_prints

ROUND = plan.BROKER_ROUND
LONG = ROUND.data_seed(1)

# Drawn once from Random(20261225) and committed before the round (owner, 2026-12-21).
PINNED = [
    (plan.SENDING, plan.HARD, 50.54, 6.14), (plan.SENDING, plan.RESTART, 45.54, 0.0),
    (plan.SENDING, plan.HARD, 30.19, 0.02), (plan.BACKLOG, plan.HARD, 2.25, 8.16),
    (plan.BACKLOG, plan.RESTART, 0.45, 0.0), (plan.BACKLOG, plan.RESTART, 3.82, 0.0)]


def test_the_broker_round_draws_its_pinned_stops() -> None:
    stops = plan.draw_broker()
    assert ROUND.seed == 20261225 and ROUND.number not in plan.ROUNDS
    assert [(s.when, s.how, s.delay_s, s.hold_s) for s in stops] == PINNED
    assert [s.i for s in stops] == [1, 2, 3, 4, 5, 6] and plan.draw_broker() == stops
    used = [r.data_seed(k) for r in plan.ROUNDS.values() for k in range(1, 5)]
    assert not set(used) & {ROUND.data_seed(k) for k in range(1, 5)}


# --- the fakes print a time as Docker does ---------------------------------------------------

@pytest.fixture
def in_kolkata(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """This process's local time is UTC+05:30, whatever the machine is set to."""
    with monkeypatch.context() as m:
        m.setenv("TZ", "Asia/Kolkata")
        time.tzset()
        yield
    time.tzset()


def test_the_fakes_print_a_time_as_docker_does(in_kolkata: None) -> None:
    """And docker_time() reads it far from UTC, where a zone lost on the way moves it by 5.5 h."""
    assert time.timezone == -19800                    # the fixture works
    real = "2026-12-23T05:59:04.561139285Z"           # docker inspect: this project's Kafka
    assert ss.docker_time(real) == ss.log_time("2026-12-23T05:59:04.561139+00:00")
    for t in (1.0, 1_000_000.25, 1_000_123.456789, 1_798_005_544.561139):
        text = docker_prints(t)
        assert re.sub(r"\d", "0", text) == re.sub(r"\d", "0", real)
        assert ss.docker_time(text) == pytest.approx(t, abs=1e-6)


# --- a fake broker beside the fake job ------------------------------------------------------

class BrokerFake(FakeOps):
    """`plant`: codes {stop: exit code}, oom_stop, same_start, job_dies {stop: exit code},
    exit_takes {stop: seconds from the signal to the broker's exit}, kill_takes (seconds until
    Docker says a killed broker is down), offsets_fail (how often Kafka's offsets tool fails),
    truncate (messages gone from the end), kafka_loses / lose (event id endings), silent
    (never answers again), deaf (the event listener's stream broke), no_buffer, too_late (the
    broker stops that come after bronze's commit)."""

    BOOT_S, MESSAGES = 8.0, 230                       # one message every 2.2 s, as the real run

    def __init__(self, **plant: Any) -> None:
        super().__init__(**plant)
        self.kafka_up, self.answers_at, self.kafka_started = True, 0.0, 1.0
        self.events: list[dict[str, Any]] = []
        self.stop_no, self.closed = 0, False
        self.created: dict[int, float] = {}
        self.acked: dict[int, float] = {}
        self.down_seen_at, self.job_ended = 0.0, None
        self.offsets_failed = 0
        self.commits = [(0.0, 0)]                     # (when, rows bronze then held)

    def listen(self) -> None:
        pass

    def close(self) -> None:
        self.closed = True

    def kafka_events(self) -> list[dict[str, Any]]:
        return [] if self.plant.get("deaf") else list(self.events)

    def recent_kafka_events(self, since: float) -> list[dict[str, Any]]:
        return [] if self.plant.get("no_buffer") else [e for e in self.events if e["at"] >= since]

    def kafka_state(self) -> dict[str, Any]:
        return {"Running": self.kafka_up or self.t < self.down_seen_at, "OOMKilled": False,
                "StartedAt": docker_prints(self.kafka_started)}

    def down(self, code: int) -> None:
        self.stop_no += 1
        self.kafka_up = False
        code = (self.plant.get("codes") or {}).get(self.stop_no, code)
        job = (self.plant.get("job_dies") or {}).get(self.stop_no)
        if job is not None:                           # its listeners close first of all
            self.t += 0.1
            self.up, self.exit, self.job_ended = False, job, self.t
            self.line(self.t - self.started,
                      "query terminated with error; stopping the pipeline (D2.3)",
                      query="bronze", error="planted: broker gone")
        self.t += (self.plant.get("exit_takes") or {}).get(self.stop_no, 0.0)
        if self.plant.get("oom_stop") == self.stop_no:
            self.events.append({"at": self.t, "action": "oom", "exit_code": None})
        self.events.append({"at": self.t, "action": "die", "exit_code": code})

    def state(self) -> dict[str, Any]:
        st = super().state()
        if not self.up and self.job_ended is not None:
            st["FinishedAt"] = docker_prints(self.job_ended)
        return st

    def not_at_rest(self) -> list[str]:
        if self.stop_no and self.offsets_failed < self.plant.get("offsets_fail", 0):
            self.offsets_failed += 1
            raise CommandError("kafka-get-offsets failed: planted")
        return super().not_at_rest()

    def kafka_kill(self) -> None:
        self.down(137)
        self.down_seen_at = self.t + self.plant.get("kill_takes", 0.0)

    def kafka_restart(self) -> None:
        self.down(143)
        self.kafka_start()

    def kafka_start(self) -> None:
        if self.t < self.down_seen_at:                # Docker: it runs already, nothing to do
            return
        self.t += 0.3
        self.kafka_up = True
        if self.plant.get("same_start") != self.stop_no:
            self.kafka_started = self.t
        self.answers_at = self.t + self.BOOT_S
        self.events.append({"at": self.t, "action": "start", "exit_code": None})

    def end_offsets(self) -> dict[int, int] | None:
        self.work()
        if not self.kafka_up or self.t < self.answers_at or (
                self.stop_no and self.plant.get("silent")):
            return None
        gone = self.plant.get("truncate", 0) if self.stop_no else 0
        return {0: len(self.kafka) - gone}

    def bronze_version(self) -> int:
        return self.done                              # one "version" per row

    def bronze_rows_by(self, after_version: int, t: float) -> int:
        if self.stop_no in (self.plant.get("too_late") or ()):
            return len(self.kafka) - after_version
        return max([d for at, d in self.commits if at <= t], default=0) - after_version

    def bronze_batches(self) -> CheckpointState:
        self.work()
        reading = (self.up and self.done < len(self.kafka)
                   and self.t - self.started > QUERY["bronze"] + 1.3)
        return CheckpointState("b", self.batch + reading, self.batch)

    def work(self) -> None:
        super().work()
        if self.commits[-1][1] != self.done:
            self.commits.append((self.t, self.done))
        for o in range(len(self.kafka)):
            if o not in self.created:
                self.created[o] = self.t
                self.acked[o] = max(self.t, self.answers_at) + 0.02

    def send_log(self, send: FakeSend) -> list[str]:
        def line(at: float, **kw: Any) -> str:
            return json.dumps({"ts": datetime.fromtimestamp(at, UTC).isoformat(), **kw})
        return [line(send.began, msg="generated events")] + [
            line(at, msg="delivered", partition=0, offset=o) for o, at in self.acked.items()]

    def read_kafka(self, m: Manifest) -> list[tuple[int, int, str, float]]:
        r = (m.kafka_offsets or {})[0]
        return [(0, o, e, self.created[o]) for o, e in self.kafka if r.min <= o <= r.max
                and not e.endswith(self.plant.get("kafka_loses", "?"))]

    def failed_deliveries(self, m: Manifest) -> int:
        return 0


@pytest.fixture(autouse=True)
def _plain_rules(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(chaos, "rule_verdicts", lambda report: report["rules"])


def play(**plant: Any) -> tuple[int, dict[str, Any], BrokerFake]:
    ops = BrokerFake(**plant)
    ev: dict[str, Any] = {"round": 5, "seed": ROUND.seed, "stops": []}
    code = chaos.play(ROUND, ops, ev, chaos_broker.run_round, judge.broker_round_problems)
    json.dumps(chaos_broker.summary_of(ev), default=str)
    return code, ev, ops


def test_a_good_round_passes_and_shows_what_it_exercised() -> None:
    code, ev, ops = play()
    assert ev["problems"] == [] and code == EXIT_PASS
    assert [(s["when"], s["how"], s["delay_s"], s["hold_s"]) for s in ev["stops"]] == PINNED
    assert [s["exit_codes"] for s in ev["stops"]] == [[137], [143], [137], [137], [143], [143]]
    assert all(s["producer"]["exercised"] for s in ev["stops"][:3])
    assert all(s["unread"] == 5 for s in ev["stops"][3:])
    assert all(s["exercised"] and s["unread_when_answered"] == 5 for s in ev["stops"][3:])
    assert [r["name"] for r in ev["runs"]] == ["long run", *(f"smoke-config run {n}"
                                                            for n in (1, 2, 3))]
    assert len(ev["job_starts"]) == 4 and ops.closed and not ops.up and ops.kafka_up


def test_the_job_is_started_again_after_exit_1_from_a_broker_stop() -> None:
    code, ev, _ = play(job_dies={1: 1, 4: 1})
    assert code == EXIT_PASS and ev["problems"] == []
    ended = [s["ended"] for s in ev["job_starts"] if s["ended"]]
    assert [e["during_outage_of"] for e in ended] == [[1], [4]]
    assert ended[0]["errors"] == ["planted: broker gone"] and len(ev["job_starts"]) == 6
    # it failed during the outage, not long after it (REPORTED, for the reader to judge)
    assert all(-60 < e["after_broker_answered_s"] < 0 for e in ended)
    assert all("after_broker_answered_s" in x for x in chaos_broker.summary_of(ev)["job_exits"])


def test_a_job_that_fails_before_the_brokers_own_exit_is_excused_too() -> None:
    """A graceful stop closes the broker's listeners seconds before its container exits: what
    counts is that the stop was sent while the job ran."""
    code, ev, _ = play(job_dies={2: 1}, exit_takes={2: 4.0})
    assert code == EXIT_PASS and ev["problems"] == []
    stop, ended = ev["stops"][1], ev["job_starts"][0]["ended"]
    finished = ev["job_starts"][0]["started_at"] + ended["after_start_s"]
    assert stop["sent_at"] < finished < stop["down_at"] and ended["during_outage_of"][-1] == 2
    assert stop["exit_after_s"] == 4.1 and stop["answered_after_s"] > 4.1 + BrokerFake.BOOT_S


@pytest.mark.parametrize("exit_code", [0, 2, 137])
def test_any_other_end_of_the_job_halts(exit_code: int) -> None:
    code, ev, _ = play(job_dies={2: exit_code})
    assert code == EXIT_VERIFY and len(ev["job_starts"]) == 1 and "runs" not in ev
    assert any(f"ended on its own with exit {exit_code}" in x for x in ev["problems"])


def test_a_job_that_ends_without_a_broker_stop_halts() -> None:
    code, ev, _ = play(dies_in_start=1)
    assert code == EXIT_VERIFY and any("broker stops during that start: none" in x
                                       for x in ev["problems"])


def test_a_refused_start_halts() -> None:
    code, ev, _ = play(refuse_start=2)
    assert code == EXIT_VERIFY and any("the job refused its start" in x for x in ev["problems"])
    assert "runs" not in ev


# --- a broker stop counts only if it is proven ----------------------------------------------

@pytest.mark.parametrize(("plant", "text"), [
    ({"codes": {1: 0}}, "not proven: exit codes [0]"),            # a kill that was no kill
    ({"codes": {2: 137}}, "not proven: exit codes [137]"),        # a graceful stop that was one
    ({"oom_stop": 3}, "OOM killed"),
    ({"same_start": 1}, "not proven: start time"),
    ({"silent": True}, "did not answer again"),
    ({"truncate": 20}, "LOST by Kafka: end offsets went back")])
def test_an_unproven_or_bad_broker_stop_halts(plant: dict[str, Any], text: str) -> None:
    code, ev, _ = play(**plant)
    assert code == EXIT_VERIFY and any(text in x for x in ev["problems"]), ev["problems"]
    assert "runs" not in ev


def test_a_killed_broker_is_started_only_once_it_is_down() -> None:
    """`docker start` on a container that still runs does nothing, and stop 3 holds only
    0.02 s: without the wait the broker would stay down."""
    code, ev, ops = play(kill_takes=1.0)
    assert code == EXIT_PASS and ev["problems"] == [] and ops.kafka_up
    code, ev, _ = play(kill_takes=100.0)
    assert code == EXIT_VERIFY and "the broker still runs 15 s after SIGKILL" in ev["halted"]


def test_a_hiccup_of_kafkas_offsets_tool_does_not_end_the_round() -> None:
    code, ev, ops = play(offsets_fail=3)
    assert code == EXIT_PASS and ev["problems"] == [] and ops.offsets_failed == 3
    code, ev, _ = play(offsets_fail=10**6)
    assert code == EXIT_VERIFY and "not at rest after 420 s: not readable yet" in ev["halted"]


def test_a_broken_event_stream_falls_back_to_dockers_buffer() -> None:
    code, ev, _ = play(deaf=True)
    assert code == EXIT_PASS and ev["problems"] == []
    assert [s["exit_codes"] for s in ev["stops"]] == [[137], [143], [137], [137], [143], [143]]
    assert {s["proof"] for s in ev["stops"]} == {"docker's buffer"}
    code, ev, _ = play(deaf=True, no_buffer=True)
    assert code == EXIT_VERIFY and any("not proven: exit codes []" in x for x in ev["problems"])
    code, ev, _ = play()
    assert not any("proof" in s for s in ev["stops"])


def test_no_exit_event_is_no_proof() -> None:
    rec = {"how": plan.HARD, "exit_codes": [], "oom": False, "started_before": "a",
           "started_after": "b", "answered_after_s": 9.0, "end_before": {}, "end_after": {}}
    assert "not proven" in judge.broker_stop_problems(rec)[0]
    assert judge.broker_stop_problems({**rec, "exit_codes": [137]}) == []
    assert judge.broker_stop_problems({**rec, "exit_codes": [137, 137]})


# --- which side lost it ----------------------------------------------------------------------

def test_a_loss_in_the_job_is_pinned_on_the_job() -> None:
    code, ev, _ = play(lose=f"{LONG}-3")
    text = "\n".join(ev["problems"])
    assert code == EXIT_VERIFY and "LOST by the job: 1" in text and "LOST by Kafka" not in text


def test_a_loss_in_kafka_is_pinned_on_kafka_even_if_the_lake_has_it() -> None:
    code, ev, _ = play(kafka_loses=f"{LONG}-3")
    text = "\n".join(ev["problems"])
    assert code == EXIT_VERIFY and "LOST by the job" not in text
    assert "LOST by Kafka: 1 acknowledged ids are not in the topic (1 of them are in the lake" \
        in text


def test_a_planted_duplicate_fails_the_broker_round() -> None:
    code, ev, _ = play(double=f"{LONG}-3")
    assert code == EXIT_VERIFY
    assert any("DUPLICATE event_id in silver" in x for x in ev["problems"])


# --- did the producer hit the outage? --------------------------------------------------------

@pytest.mark.parametrize(("created", "delivered", "hit"), [
    (105.0, 112.0, True),              # sent while the broker was down
    (99.9, 112.0, True),               # sent before, acknowledged after
    (90.0, 90.02, False),              # done before
    (113.0, 113.02, False),            # sent after it answered
    (111.9, 112.02, False)])           # no real wait
def test_sending_hits(created: float, delivered: float, hit: bool) -> None:
    rec = {"down_at": 100.0, "answered_at": 112.0}
    out = judge.sending_hits(rec, [{"created": created, "delivered": delivered}])
    assert out["exercised"] is hit


def test_a_stop_the_producer_missed_is_reported_not_failed() -> None:
    code, ev, _ = play(long_run_s=100.0)          # over before the second stop
    assert code == EXIT_PASS
    assert [s["producer"]["exercised"] for s in ev["stops"][:3]] == [True, False, False]
    assert [s["still_sending"] for s in ev["stops"][:3]] == [True, False, False]


def test_a_stop_after_the_read_is_reported_as_not_exercised() -> None:
    """Owner, 2026-12-22 (decision 1 A): S8.1's stop 6 was sent 0.2 s after bronze's commit."""
    code, ev, _ = play(too_late=(6,))
    assert code == EXIT_PASS and ev["problems"] == []
    got = [(s["unread"], s["unread_when_answered"], s["exercised"]) for s in ev["stops"][3:]]
    assert got == [(5, 5, True), (5, 5, True), (0, 0, False)]
    assert [s["exercised"] for s in chaos_broker.summary_of(ev)["stops"][3:]] == [
        True, True, False]


@pytest.mark.parametrize(("stopped", "answered", "want"), [
    (0, 0, (12, 12, True)),            # nothing read before the broker was back
    (0, 7, (12, 5, True)),             # a part was still unread then
    (0, 12, (12, 0, False)),           # the batch in flight needed the broker no more
    (12, 12, (0, 0, False))])          # sent after bronze's commit
def test_backlog_hits(stopped: int, answered: int, want: tuple[int, int, bool]) -> None:
    out = judge.backlog_hits(12, stopped, answered)
    assert (out["unread"], out["unread_when_answered"], out["exercised"]) == want


def test_rows_are_counted_from_bronzes_own_commits_by_their_time(tmp_path: Path) -> None:
    log = tmp_path / "_delta_log"
    log.mkdir()
    for v, (rows, at) in enumerate([(100, 50.0), (3, 200.0), (4, 300.0)]):
        add = {"add": {"path": f"f{v}", "dataChange": True,
                       "stats": json.dumps({"numRecords": rows})}}
        f = log / f"{v:020d}.json"
        f.write_text(json.dumps(add) + "\n")
        os.utime(f, (at, at))
    by = chaos_broker.rows_committed_by
    assert [by(tmp_path, 0, t) for t in (199.0, 200.0, 299.9, 301.0)] == [0, 3, 3, 7]
    assert by(tmp_path, -1, 60.0) == 100 and by(tmp_path, 2, 999.0) == 0
    assert by(tmp_path / "no_table", -1, 999.0) == 0


def test_docker_events_and_delivery_lines_are_parsed() -> None:
    d = {"Action": "die", "timeNano": 1_500_000_000,
         "Actor": {"Attributes": {"exitCode": "137"}}}
    assert chaos_broker.parse_events([json.dumps(d), '{"Action": "di']) == [
        {"at": 1.5, "action": "die", "exit_code": 137}]
    line = json.dumps({"ts": "1970-01-01T00:00:02+00:00", "msg": "delivered", "partition": 1,
                       "offset": 7})
    assert chaos_broker.delivery_times([line, "noise"]) == {(1, 7): 2.0}
