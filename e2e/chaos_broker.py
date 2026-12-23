"""make chaos-broker: stop the Kafka broker six times, under load, and judge (slice 8, D4.8).

    make chaos-broker NMT=1                  round 5: three `docker restart`, three SIGKILL
    python -m e2e.chaos_broker --dry-run     print its stops only

The round:
    1. preconditions as in the other chaos rounds; the job starts
    2. while a realtime run is being sent (late events, copies, shuffle), three broker stops
    3. three times: stop the job, send a small run, start the job, and stop the broker while
       bronze reads that backlog
    4. until the lake is at rest; graceful stop; the judging

The job may end with exit 1 because its broker went away: the harness starts it again once the
broker answers (its restart policy is "no"). Any other end is a STOP.

Proof that a broker stop happened: Docker's own events (one exit, with the right code, no OOM
kill) and a new start time. Docker keeps only its last 256 events (about a minute here), so a
listener writes them to a file during the whole round. If its stream broke, that last minute is
asked instead.

Who lost it? Every run is read back from Kafka too. An acknowledged id that is not in the topic
was lost by Kafka; one that is in the topic but not in the lake was lost by the job.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict
from pathlib import Path
from typing import Any

from common import delta_log
from common.manifest_reader import Manifest
from e2e import chaos
from e2e import chaos_judge as judge
from e2e import chaos_plan as plan
from e2e import smoke_faults as sf
from e2e import smoke_stop as ss
from e2e.chaos import Halt, log_facts, say
from e2e.docker_ops import CommandError, container_state, run
from e2e.orchestrator import EXIT_PASS, KAFKA_CONTAINER
from e2e.timing_check import SetupError, read_run

BOOTSTRAP = "localhost:9092"
ANSWER_TIMEOUT_S = 120.0
DOWN_TIMEOUT_S = 15.0
EVENTS = ["docker", "events", "--format", "{{json .}}", "--filter", "event=die", "--filter",
          "event=oom", "--filter", "event=start", "--filter"]        # + container=<name>
MAX_JOB_STARTS = 16


class BrokerOps(chaos.Ops):
    """chaos.Ops, and what the broker round does to Kafka."""

    def __init__(self, topic: str) -> None:
        super().__init__(topic)
        self._events_file = Path(tempfile.mkdtemp(prefix="chaos_events_")) / "kafka.jsonl"
        self._events: subprocess.Popen[bytes] | None = None

    def listen(self) -> None:
        """Write Kafka's container events (die, oom, start) to a file from now on."""
        with self._events_file.open("wb") as fh:
            self._events = subprocess.Popen([*EVENTS, f"container={KAFKA_CONTAINER}"],
                                            stdout=fh, stderr=subprocess.DEVNULL)
        self.sleep(1.0)
        if self._events.poll() is not None:
            raise Halt("docker events ended at once: broker stops could not be proven")

    def close(self) -> None:
        if self._events is not None:
            self._events.terminate()

    def kafka_events(self) -> list[dict[str, Any]]:
        return parse_events(self._events_file.read_text(encoding="utf-8").splitlines())

    def recent_kafka_events(self, since: float) -> list[dict[str, Any]]:
        """The same from Docker's own buffer, which holds about the last minute."""
        res = run([*EVENTS, f"container={KAFKA_CONTAINER}", "--since", f"{since:.3f}",
                   "--until", f"{self.now():.3f}"], timeout=30)
        return parse_events(res.stdout.splitlines())

    def kafka_state(self) -> dict[str, Any]:
        res = run(["docker", "inspect", "-f", "{{json .State}}", KAFKA_CONTAINER], timeout=20)
        return json.loads(res.stdout)

    def kafka_restart(self) -> None:
        self._must(["docker", "restart", "-t", "60", KAFKA_CONTAINER], 120)

    def kafka_kill(self) -> None:
        self._must(["docker", "kill", "--signal", "KILL", KAFKA_CONTAINER], 60)

    def kafka_start(self) -> None:
        self._must(["docker", "start", KAFKA_CONTAINER], 60)

    @staticmethod
    def _must(cmd: list[str], timeout: float) -> None:
        res = run(cmd, timeout=timeout)
        if res.returncode != 0:
            raise Halt(f"{' '.join(cmd)}: {res.stderr.strip()[-300:]}")

    def end_offsets(self) -> dict[int, int] | None:
        """Kafka's end offsets, or None while the broker does not answer. A new consumer each
        time, so an old connection's back-off does not count as outage."""
        from confluent_kafka import Consumer, KafkaException, TopicPartition

        c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "valkyrie-chaos-probe",
                      "enable.auto.commit": False, "log_level": 0})
        try:
            md = c.list_topics(topic=self.topic, timeout=1.0).topics[self.topic]
            if md.error is not None or not md.partitions:
                return None
            return {p: c.get_watermark_offsets(TopicPartition(self.topic, p), timeout=2.0,
                                               cached=False)[1] for p in md.partitions}
        except KafkaException:
            return None
        finally:
            c.close()

    def bronze_version(self) -> int:
        """Bronze's newest table version (-1: no table yet)."""
        v = delta_log.current_version(sf.PATHS["bronze"])
        return -1 if v is None else v

    def bronze_rows_by(self, after_version: int, t: float) -> int:
        """Rows that bronze's table got after that version and up to the moment `t`: its commit
        files say how many, their times say when."""
        return rows_committed_by(sf.PATHS["bronze"], after_version, t)

    def read_kafka(self, m: Manifest) -> list[tuple[int, int, str, float]]:
        """The run read back from Kafka: (partition, offset, event_id, CreateTime in s)."""
        try:
            rows = read_run(m, BOOTSTRAP, 60.0)
        except SetupError as exc:
            raise Halt(f"{m.path.name} could not be read back from Kafka: {exc}") from exc
        return [(r.partition, r.offset, r.event_id, r.create_time_ms / 1000) for r in rows]

    def send_log(self, send: Any) -> list[str]:
        return send.log.read_text(encoding="utf-8").splitlines()

    def failed_deliveries(self, m: Manifest) -> int:
        doc = json.loads(m.path.read_text(encoding="utf-8"))
        return int(doc["totals"]["events_failed"])


def rows_committed_by(table: Path, after_version: int, t: float) -> int:
    """Rows appended by the commits after `after_version` whose file is not newer than `t`."""
    newest = delta_log.current_version(table)
    v = after_version
    while newest is not None and v < newest and (
            table / "_delta_log" / f"{v + 1:020d}.json").stat().st_mtime <= t:
        v += 1
    return delta_log.appended_between(table, after_version, v).rows


def parse_events(lines: Sequence[str]) -> list[dict[str, Any]]:
    """Docker's events as {at (epoch s), action, exit_code}."""
    out = []
    for x in lines:
        try:
            d = json.loads(x)
        except ValueError:                       # the last line, still being written
            continue
        code = ((d.get("Actor") or {}).get("Attributes") or {}).get("exitCode")
        out.append({"at": d["timeNano"] / 1e9, "action": d["Action"],
                    "exit_code": None if code is None else int(code)})
    return out


def delivery_times(lines: Sequence[str]) -> dict[tuple[int, int], float]:
    """(partition, offset) -> when the simulator got the broker's acknowledgement, from its
    own log (--log-level DEBUG prints one "delivered" line per message)."""
    return {(r["partition"], r["offset"]): ss.log_time(r["ts"]) or 0.0
            for r in ss.records(lines, "delivered")}


class Job:
    """The streaming job over the round: started, watched, and started again after a broker
    stop ended it with exit 1."""

    def __init__(self, ops: Any, ev: dict[str, Any]) -> None:
        self.ops, self.ev = ops, ev
        self.started, self.mem = 0.0, None
        self.rec: dict[str, Any] = {}

    def start(self) -> None:
        if len(self.ev["job_starts"]) >= MAX_JOB_STARTS:
            raise Halt(f"the job was started {MAX_JOB_STARTS} times")
        self.started = self.ops.start()
        self.mem = self.ops.memory()
        self.rec = {"started_at": self.started, "refused": [], "not_started": None,
                    "ended": None, "memory": None}
        self.ev["job_starts"].append(self.rec)

    def watch(self) -> None:
        """Still running? If a broker stop ended it, start it again; else Halt."""
        st = self.ops.state()
        if st.get("Running"):
            return
        lines = self.ops.logs(self.started)
        finished = ss.docker_time(st.get("FinishedAt")) or self.ops.now()
        errors = [r.get("error") for r in ss.records(
            lines, "query terminated with error; stopping the pipeline (D2.3)")]
        self.rec["ended"] = {
            "exit_code": st.get("ExitCode"), "oom_killed": bool(st.get("OOMKilled")),
            "after_start_s": round(finished - self.started, 1),
            "refused": [x for x in log_facts(lines)["refused"] if "start-up refused" in x],
            "during_outage_of": [s["i"] for s in self.ev["stops"]
                                 if self.started <= s["sent_at"] <= finished],
            "after_broker_answered_s": self.since_last_answer(finished),
            "errors": errors[:3], "last_line": log_facts(lines)["last_line"]}
        self.rec["memory"] = self.mem.result(bool(st.get("OOMKilled")))
        if problems := judge.job_exit_problems(self.rec["ended"]):
            raise Halt("; ".join(problems))
        say(f"      the job ended with exit 1 after broker stop "
            f"{self.rec['ended']['during_outage_of']}; starting it again")
        self.start()

    def since_last_answer(self, t: float) -> float | None:
        """REPORTED: a job that fails long after the broker was back did not fail because of
        it. Below 0: it failed during the outage."""
        answered = [s["answered_at"] for s in self.ev["stops"] if s["answered_at"]]
        return round(t - answered[-1], 1) if answered else None

    def wait_queries(self, names: set[str]) -> float:
        """Until these queries logged "query started"; the time of the last of them."""
        deadline = self.ops.now() + 2 * chaos.START_TIMEOUT_S
        while True:
            self.watch()
            lines = self.ops.logs(self.started)
            found = {r.get("name"): ss.log_time(r["ts"]) for r in ss.records(lines,
                                                                            "query started")}
            if names <= set(found):
                return max(found[n] for n in names)
            if self.ops.now() > deadline:
                self.rec["not_started"] = f"no 'query started' for {sorted(names)}"
                raise Halt(self.rec["not_started"])
            self.ops.sleep(0.5)

    def ready(self) -> None:
        self.wait_queries({"bronze", "silver"})

    def rest(self, what: str) -> float:
        """Until everything sent so far is through silver; seconds waited."""
        t0 = self.ops.now()
        while True:
            self.watch()
            try:
                why = self.ops.not_at_rest()
            # a file changed while it was read, or Kafka's own tool failed right after a restart
            except (CommandError, OSError, ValueError) as exc:
                why = [f"not readable yet: {exc!r}"]
            if not why:
                return round(self.ops.now() - t0, 1)
            if self.ops.now() - t0 > chaos.REST_TIMEOUT_S:
                raise Halt(f"{what}: not at rest after {chaos.REST_TIMEOUT_S:.0f} s: "
                           f"{'; '.join(why)}")
            self.ops.sleep(2.0)

    def stop(self, what: str) -> dict[str, Any]:
        out = chaos.graceful_stop(self.ops, what)
        self.rec["memory"] = self.mem.result(out["oom_killed"])
        return out

    def wait_until(self, t: float) -> None:
        while self.ops.now() < t:
            self.watch()
            self.ops.sleep(min(1.0, max(0.05, t - self.ops.now())))


def wait_down(ops: Any) -> None:
    """Until Docker says that the killed broker is down. `docker start` before that would do
    nothing, and the broker would then stay down."""
    t0 = ops.now()
    while ops.kafka_state().get("Running"):
        if ops.now() - t0 > DOWN_TIMEOUT_S:
            raise Halt(f"the broker still runs {DOWN_TIMEOUT_S:.0f} s after SIGKILL")
        ops.sleep(0.1)


def broker_stop(stop: plan.BrokerStop, ops: Any, ev: dict[str, Any], **facts: Any
                ) -> dict[str, Any]:
    """Stop the broker the drawn way, bring it back, and record the proof."""
    rec: dict[str, Any] = {**stop.to_json(), **facts}
    before, seen = ops.kafka_state(), len(ops.kafka_events())
    rec["started_before"], rec["end_before"] = before["StartedAt"], ops.end_offsets()
    # The rest stays like this if the stop fails halfway. sent_at: a graceful stop closes its
    # listeners from here on. down_at: the exit, by Docker's own clock once its event is read.
    rec["sent_at"] = ops.now()
    rec.update(down_at=rec["sent_at"], answered_at=None, answered_after_s=None, exit_codes=[],
               oom=False, started_after=None, end_after=None, over_outage_limit=False)
    ev["stops"].append(rec)
    try:
        if stop.how == plan.HARD:
            ops.kafka_kill()
            wait_down(ops)
            ops.sleep(stop.hold_s)
            ops.kafka_start()
        else:
            ops.kafka_restart()
    finally:
        if not ops.kafka_state().get("Running"):  # never leave Kafka down
            ops.kafka_start()
    ends, t0 = None, ops.now()
    while ends is None and ops.now() - t0 < ANSWER_TIMEOUT_S:
        ends = ops.end_offsets()
        if ends is None:
            ops.sleep(0.25)
    rec["answered_at"] = ops.now()
    ops.sleep(0.5)                                # the listener writes a moment later
    events = ops.kafka_events()[seen:]
    if not any(e["action"] == "die" for e in events):          # did the listener's stream break?
        events, rec["proof"] = ops.recent_kafka_events(rec["sent_at"]), "docker's buffer"
    dies = [e for e in events if e["action"] == "die"]
    if dies:
        rec["down_at"] = dies[0]["at"]
    rec.update(exit_codes=[e["exit_code"] for e in dies],
               oom=any(e["action"] == "oom" for e in events)
               or bool(ops.kafka_state().get("OOMKilled")),
               started_after=ops.kafka_state()["StartedAt"], end_after=ends,
               exit_after_s=round(rec["down_at"] - rec["sent_at"], 2),
               answered_after_s=None if ends is None
               else round(rec["answered_at"] - rec["sent_at"], 2))
    rec["over_outage_limit"] = (rec["answered_after_s"] or 0) > plan.OUTAGE_LIMIT_S
    say(f"      broker stop {stop.i} ({stop.how}, {stop.when}): exit {rec['exit_codes']} after "
        f"{rec['exit_after_s']} s, answered again {rec['answered_after_s']} s after the stop was "
        "sent")
    if problems := judge.broker_stop_problems(rec):
        raise Halt(f"broker stop {stop.i}: " + "; ".join(problems))
    return rec


def run_round(rnd: plan.Round, ops: Any, ev: dict[str, Any]) -> None:
    """Round 5; fills `ev`. Raises Halt at the first problem."""
    stops = plan.draw_broker(rnd)
    ev.update(planned_stops=len(stops), job_starts=[])
    say("[1] preconditions, then the job starts")
    ev["pre"] = ops.preflight()
    ev["before"], ev["tables_before"] = asdict(ops.snapshot()), ops.lake_state()
    sent: list[tuple[str, Manifest]] = []
    job, long_run = Job(ops, ev), None
    ops.listen()
    try:
        job.start()
        job.ready()
        say("[2] the long run starts; three broker stops while it sends")
        long_run = ops.background_send(plan.CHAOS_CONFIG, rnd.data_seed(1),
                                       ("--log-level", "DEBUG"))
        wait_sending(ops, long_run)
        for stop in stops[:3]:
            job.ready()
            job.wait_until(ops.now() + stop.delay_s)
            broker_stop(stop, ops, ev, still_sending=long_run.running())
        while long_run.running():
            job.watch()
            ops.sleep(2.0)
        m = long_run.finish(failures_ok=True)
        sent.append(("long run", m))
        judge_sending(ops, ev, long_run, m)
        say("[3] three broker stops while the job reads a backlog")
        for n, stop in enumerate(stops[3:], 2):
            sent.append(backlog_stop(
                stop, rnd.data_seed(n), f"smoke-config run {n - 1}", ops, ev, job,
                lambda s=stop: job.wait_until(job.wait_queries({"bronze"}) + s.delay_s)))
        say("[4] until everything sent is through silver; graceful stop")
        job.ready()
        ev["at_rest_after_s"] = job.rest("after the last broker stop")
        ev["final_stop"] = job.stop("after the round")
        ev["not_idle"] = ops.not_at_rest()
    finally:
        ops.close()
        if long_run is not None and long_run.running():
            say("      waiting for the long run to end, so that its manifest is written")
            ev["long_run_manifest"] = chaos.finish_quietly(long_run)
    say("[5] judging: verify each run, read it back from Kafka, count ids, gold")
    judge_runs(ops, ev, sent)


def backlog_stop(stop: plan.BrokerStop, seed: int, name: str, ops: Any, ev: dict[str, Any],
                 job: Job, wait: Callable[[], None]) -> tuple[str, Manifest]:
    """Stop the job at rest, send a small run, start the job, `wait`, and stop the broker while
    bronze reads that backlog. Nothing else is sent, so every row bronze gets is of this run."""
    job.ready()
    job.rest(f"before broker stop {stop.i}")
    job.stop(f"before broker stop {stop.i}")
    version = ops.bronze_version()
    m = ops.send(name, plan.SMOKE_CONFIG, seed)
    job.start()
    wait()
    rec = broker_stop(stop, ops, ev)
    rec.update(judge.backlog_hits(sum(r.count for r in (m.kafka_offsets or {}).values()),
                                  ops.bronze_rows_by(version, rec["sent_at"]),
                                  ops.bronze_rows_by(version, rec["answered_at"])))
    say(f"      broker stop {stop.i}: {rec['unread']} of the run's messages unread when it was "
        f"sent, {rec['unread_when_answered']} when the broker answered again"
        + ("" if rec["exercised"] else ": NOT EXERCISED, it came after the read"))
    return name, m


def judge_runs(ops: Any, ev: dict[str, Any], sent: Sequence[tuple[str, Manifest]]) -> None:
    """The judging of every round, and each run read back from Kafka."""
    tables = chaos.judge_data(ops, ev, sent)
    for entry, (name, m) in zip(ev["runs"], sent, strict=True):
        entry["failed_deliveries"] = ops.failed_deliveries(m)
        entry["kafka"] = judge.kafka_side(chaos.sent_run(name, m),
                                          [r[:3] for r in ops.read_kafka(m)], tables)


def wait_sending(ops: Any, send: Any, timeout_s: float = 120.0) -> None:
    """Until the simulator has planned its run (it sends from then on)."""
    t0 = ops.now()
    while not ss.records(ops.send_log(send), "generated events"):
        if not send.running() or ops.now() - t0 > timeout_s:
            raise Halt("the long run did not begin to send")
        ops.sleep(0.5)


def judge_sending(ops: Any, ev: dict[str, Any], send: Any, m: Manifest) -> None:
    """REPORTED: which of the three stops the producer's own record shows it hit."""
    delivered = delivery_times(ops.send_log(send))
    msgs = [{"created": created, "delivered": delivered[p, o]}
            for p, o, _, created in ops.read_kafka(m) if (p, o) in delivered]
    ev["delivery_records"] = len(msgs)
    for rec in ev["stops"]:
        rec["producer"] = judge.sending_hits(rec, msgs)
        say(f"      broker stop {rec['i']}: the producer's record: {rec['producer']}")


def broker_summary(ev: Mapping[str, Any]) -> dict[str, Any]:
    """The broker's stops and the job's starts around them, for a SUMMARY line."""
    keys = ("i", "when", "how", "delay_s", "hold_s", "exit_codes", "exit_after_s",
            "answered_after_s", "over_outage_limit", "still_sending", "producer", "unread",
            "unread_when_answered", "exercised")
    starts = ev.get("job_starts") or []
    return {"stops": [{k: s[k] for k in keys if k in s} for s in ev["stops"]],
            "job_starts": len(starts),
            "job_exits": [{**{k: s["ended"][k] for k in (
                "exit_code", "after_start_s", "during_outage_of", "after_broker_answered_s")},
                           "error": (s["ended"]["errors"] or [None])[0]}
                          for s in starts if s.get("ended")]}


def runs_summary(ev: Mapping[str, Any]) -> list[dict[str, Any]]:
    return [{**chaos.run_summary(r), "kafka": r.get("kafka"),
             "failed_deliveries": r.get("failed_deliveries")} for r in ev.get("runs") or []]


def summary_of(ev: Mapping[str, Any]) -> dict[str, Any]:
    """The SUMMARY line of round 5."""
    return {"mode": "chaos-broker", "round": ev["round"], "seed": ev["seed"],
            **broker_summary(ev), "runs": runs_summary(ev), "gold": ev.get("gold"),
            "memory": chaos.worst_memory([s.get("memory") or {}
                                          for s in ev.get("job_starts") or []]),
            "problems": ev["problems"]}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    p.add_argument("--dry-run", action="store_true", help="print the round's stops only")
    chaos.common_args(p)
    args = p.parse_args(argv)
    rnd = plan.BROKER_ROUND
    say(f"chaos round {rnd.number}: seed {rnd.seed}, {rnd.data}")
    for s in plan.draw_broker(rnd):
        after = "both work again" if s.when == plan.SENDING else "bronze's 'query started'"
        say(f"      stop {s.i}: {s.how}, {s.when}, {s.delay_s:5.2f} s after {after}"
            + (f", down {s.hold_s} s" if s.how == plan.HARD else ""))
    if args.dry_run:
        return EXIT_PASS
    try:
        return chaos.run_and_report(rnd, BrokerOps, args, run_round,
                                    judge.broker_round_problems, summary_of)
    finally:
        if not container_state(KAFKA_CONTAINER).running:
            say("      Kafka is down after the round; starting it")
            run(["docker", "start", KAFKA_CONTAINER], timeout=60)


if __name__ == "__main__":
    sys.exit(main())
