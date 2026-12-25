"""make chaos: stop the streaming job at seeded random moments, restart it, judge (slice 7, D4.7).

    make chaos E2E_ARGS="--round 1" NMT=1      one round (e2e/chaos_plan.py has the five)
    python -m e2e.chaos --round 2 --dry-run    print the round's stops and data slots only
    python -m e2e.chaos --coverage A.json B.json C.json    the coverage rule over rounds

One round:
    1. preconditions: Kafka up, the job stopped, the lake at rest (nothing in flight, nothing
       unread), and no manifest with one of the round's data seeds (a round runs once)
    2. the data: rounds 1, 3, 4 start one long run in the background; round 2 sends a
       bad_first run's bad copies and waits until the job has dead-lettered them, then sends
       the rest (the valid copies, three smoke-config runs) at its slots, the job down
    3. ten times: start the job, wait for the drawn moment, stop it (SIGKILL or SIGTERM), then
       read where the stop landed from the log, the checkpoints and the table versions
       Round 7 (Phase 5, D5.6) sends event version 1 first, and version 2 from the first start
       after its end; it does not begin if the job's quality rules refuse version 2
    4. rounds 1, 3, 4, 7: one smoke-config run, the newest in event time, so R4/R5 can be judged
    5. the last start, until the lake is at rest again; graceful stop
    6. each run: verify (R0-R15), and an independent count of its ids without Spark; the
       whole lake: no duplicate; `make gold`'s run and R13

The judge is e2e/chaos_judge.py. The first problem halts the round: the job is not started
again, nothing is re-run (plan 4b). Nothing is ever deleted.

Exit codes: 0 PASS, 1 a problem (a STOP), 2 the round could not begin.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from common.delta_log import DeltaLogError
from common.manifest_reader import Manifest, ManifestError, load_manifest
from e2e import catchup, memory_sampler, nmt
from e2e import chaos_judge as judge
from e2e import chaos_plan as plan
from e2e import faults_check as fc
from e2e import gold_run as gr
from e2e import smoke_faults as sf
from e2e import smoke_gold as sg
from e2e import smoke_stop as ss
from e2e import smoke_validcopy as vc
from e2e.docker_ops import (
    COMPOSE,
    CommandError,
    container_logs,
    container_state,
    run,
)
from e2e.gated_send import GatedSend, GatedSendError
from e2e.maintenance_run import consumed_bronze_version
from e2e.orchestrator import (
    EXIT_PASS,
    EXIT_SETUP,
    EXIT_VERIFY,
    KAFKA_CONTAINER,
    SPARK_CONTAINER,
    Abort,
    rule_verdicts,
    say,
    verify_report,
)

DATA = Path("data")
MANIFESTS = Path("manifests")
CONTAINER_PEAK_GIB = 2.8                      # plan 4b, rule 4
START_TIMEOUT_S = 240.0                       # a start takes about 42 s (S6.1)
REST_TIMEOUT_S = 420.0
STOP_GRACE_S = 60                             # = the service's stop_grace_period


class Halt(Exception):
    """A problem during the round: nothing more is started (exit 1)."""


# --- the outside world (faked in tests/chaos) -------------------------------------------------

class BackgroundSend:
    """One simulator run in the background, its output kept in a file."""

    def __init__(self, config: str, seed: int, extra: Sequence[str], log: Path) -> None:
        self.seed, self.log = seed, log
        self._before = set(MANIFESTS.glob(f"run_*_seed{seed}.json"))
        self._fh = log.open("w", encoding="utf-8")
        self._proc = subprocess.Popen(
            [*COMPOSE, "--profile", "sim", "run", "--rm", "-T", "simulator", "--config", config,
             "--seed", str(seed), *extra], stdout=self._fh, stderr=subprocess.STDOUT)

    def running(self) -> bool:
        return self._proc.poll() is None

    def finish(self, timeout: float = 1200.0, failures_ok: bool = False) -> Manifest:
        """Wait for its end (exit 0 required; `failures_ok`: also 1, "some deliveries
        failed") and load its one new manifest."""
        try:
            code = self._proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            raise Halt(f"the simulator (seed {self.seed}) did not end in {timeout:.0f} s"
                       ) from exc
        finally:
            self._fh.flush()
        if code != 0 and not (failures_ok and code == 1):
            tail = "\n".join(self.log.read_text(encoding="utf-8").splitlines()[-8:])
            raise Halt(f"the simulator (seed {self.seed}) exited {code}:\n{tail}")
        found = sorted(set(MANIFESTS.glob(f"run_*_seed{self.seed}.json")) - self._before)
        if len(found) != 1:
            raise Halt(f"expected one new manifest for seed {self.seed}, found {found}")
        return checked(load_manifest(found[0]))


def checked(m: Manifest) -> Manifest:
    """A run's offsets must be its own (contiguous): nothing else was sent during it."""
    if m.kafka_offsets is None:
        raise Halt(f"{m.path}: no kafka_offsets")
    if problems := catchup.check_contiguity(m.kafka_offsets):
        raise Halt(f"{m.path.name}: offsets not contiguous: {problems}")
    return m


class SegmentMemory:
    """The job's memory over one start-to-stop segment: container peak (docker stats, every
    ~2 s) and the JVM's heap peak and GC share (Spark REST, every ~8 s; the last reading
    before the stop counts). The lines are plan 4b rule 4's absolute ones."""

    def __init__(self) -> None:
        self._stop = threading.Event()
        self._samples: list[int] = []
        self._jvm: dict[str, Any] = {"measured": False, "reason": "not read yet"}
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        n = 0
        while not self._stop.wait(1.0):
            try:
                b = memory_sampler.sample(SPARK_CONTAINER)
            except (subprocess.SubprocessError, ValueError):
                b = None
            if b:
                self._samples.append(b)
            if n % 4 == 3:
                jvm = memory_sampler.jvm_metrics("http://localhost:4040")
                if jvm.get("measured"):
                    self._jvm = jvm
            n += 1

    def result(self, oom_killed: bool) -> dict[str, Any]:
        self._stop.set()
        self._thread.join(timeout=60)
        return memory_sampler.summarize(self._samples, self._jvm, {"oom_killed": oom_killed},
                                        CONTAINER_PEAK_GIB)


class Ops:
    """Everything a round does to the outside world."""

    def __init__(self, topic: str) -> None:
        self.topic = topic
        self._created = False

    now = staticmethod(time.time)
    sleep = staticmethod(time.sleep)

    def preflight(self) -> dict[str, Any]:
        return ss.preflight(False, self.topic)

    def start(self) -> float:
        """The first start creates the container if its image or settings changed (`compose
        up`); every later one is `docker start` of the same container."""
        if not self._created:
            res = ss.up(False)
            self._created = True
        else:
            res = run(["docker", "start", SPARK_CONTAINER], timeout=60)
        if res.returncode != 0:
            raise Halt(f"could not start the job: {res.stderr.strip()[-300:]}")
        started = ss.docker_time(ss.inspect("{{json .State.StartedAt}}"))
        if started is None:
            raise Halt("the job's container has no start time")
        return started

    def rules_version(self) -> int:
        """The quality rules that the job will start with (.env or the shell)."""
        res = run([*COMPOSE, "--profile", "spark", "config", "--format", "json"], timeout=60)
        if res.returncode != 0:
            raise Abort(EXIT_SETUP, f"docker compose config: {res.stderr.strip()[-300:]}")
        return int(json.loads(res.stdout)["services"]["spark"]["environment"][
            "QUALITY_RULES_VERSION"])

    def fault_env(self) -> list[str]:
        return sf.fault_env_in_container()

    def state(self) -> dict[str, Any]:
        return ss.inspect("{{json .State}}")

    def signal(self, signal: str) -> None:
        if signal == plan.KILL:
            run(["docker", "kill", "--signal", "KILL", SPARK_CONTAINER], timeout=60)
        else:
            run(["docker", "stop", "-t", str(STOP_GRACE_S), SPARK_CONTAINER], timeout=180)

    def logs(self, since: float) -> list[str]:
        return container_logs(SPARK_CONTAINER, since=since)

    def snapshot(self) -> ss.Snapshot:
        return ss.snapshot(DATA)

    def cut(self, query_id: str | None, batch: int) -> dict[str, int | None] | None:
        """The table versions in that batch's control row."""
        rows = fc.live_rows(sf.PATHS["control"], [
            "silver_query_id", "batch_id", *(f"{k}_version" for k in fc.CUT_KEYS)])
        mine = [r for r in rows if r["silver_query_id"] == query_id and r["batch_id"] == batch]
        return fc.cut_of(mine[0]) if mine else None

    def not_at_rest(self) -> list[str]:
        """Why the job still has something to do (empty: at rest). From Kafka's end offsets
        and the checkpoints, not from the status files: those can miss a batch that was
        committed right before a kill."""
        consumed, why = consumed_bronze_version(DATA / "checkpoints" / "silver")
        return ss.idle_problems(
            self.snapshot(), ss.kafka_offsets(self.topic, "-1"),
            ss.bronze_end_offsets(DATA / "checkpoints" / "bronze", self.topic), consumed, why)

    def memory(self) -> SegmentMemory:
        return SegmentMemory()

    def background_send(self, config: str, seed: int, extra: Sequence[str]) -> BackgroundSend:
        return BackgroundSend(config, seed, extra,
                              Path(tempfile.mkdtemp(prefix="chaos_send_")) / "simulator.log")

    def send(self, label: str, config: str, seed: int) -> Manifest:
        return sf.send(seed, [], label, MANIFESTS, config)

    def gated_send(self, seed: int) -> GatedSend:
        return GatedSend(plan.PAIR_CONFIG, seed, ["--bad-copy-order", "bad_first"], MANIFESTS)

    def pair_tables(self) -> dict[str, list[dict[str, Any]]]:
        return {"silver": vc.live("silver", vc.ACCEPTED_COLS),
                "late": vc.live("late", vc.ACCEPTED_COLS), "dlq": vc.live("dlq", vc.DLQ_COLS),
                "control": vc.live("control", vc.CTL_COLS),
                "resolutions": vc.live("resolutions", vc.RES_COLS)}

    def tables(self) -> judge.Tables:
        def rows(name: str, cols: list[str]) -> list[dict[str, Any]]:
            return fc.live_rows(sf.PATHS[name], cols)

        resolved = {r["dlq_key"] for r in rows("resolutions", ["dlq_key"])}
        return judge.Tables(
            bronze=[(r["kafka_partition"], r["kafka_offset"])
                    for r in rows("bronze", ["kafka_partition", "kafka_offset"])],
            silver=[r["event_id"] for r in rows("silver", ["event_id"])],
            late=[r["event_id"] for r in rows("late", ["event_id"])],
            open_dlq=[r["event_id"] for r in rows("dlq", ["dlq_key", "key_kind", "event_id"])
                      if r["key_kind"] == "event_id" and r["dlq_key"] not in resolved],
            control=[(r["silver_query_id"], r["batch_id"])
                     for r in rows("control", ["silver_query_id", "batch_id"])])

    def lake_state(self) -> dict[str, dict[str, Any]]:
        return fc.lake_state(sf.PATHS)

    def verify(self, m: Manifest) -> tuple[int, dict[str, Any]]:
        return verify_report(m, fail_on_duplicates=True)

    def gold(self, m: Manifest) -> tuple[list[str], dict[str, Any]]:
        """`make gold`'s run, then R13 on the run it wrote."""
        rep = asdict(gr.run(gr.docker_run_gold, gr.Paths(), gold_running=gr.docker_gold_running))
        out = {"run": sg._summary_gold(rep)}
        if rep.get("exit_code") != 0:
            return [f"gold exited {rep.get('exit_code')}: {rep.get('refused') or rep}"], out
        code, report = sg._verify(m, ["--layer", "gold"])
        out["r13"] = sg.r13_of(report)[0]
        problems = sg.judge_r13(report, want_run=(rep.get("gold") or {}).get("run_id"))
        return problems + ([f"verify gold exited {code}"] if code else []), out


# --- one start and its stop -------------------------------------------------------------------

def wait_started(ops: Any, started: float) -> tuple[float | None, str | None]:
    """(epoch seconds of the later "query started" line, None), or (None, why not)."""
    deadline = started + START_TIMEOUT_S
    while True:
        running = ops.state().get("Running")      # before the log: its last lines are then in it
        lines = ops.logs(started)
        tl = ss.startup_timeline(lines)
        if {"bronze", "silver"} <= set(tl["queries_started"]):
            return max(ss.log_time(r["ts"]) for r in ss.records(lines, "query started")), None
        if tl["refused"]:
            return None, "refused"
        if not running:
            return None, "the job stopped on its own"
        if ops.now() > deadline:
            return None, f"no 'query started' for both queries within {START_TIMEOUT_S:.0f} s"
        ops.sleep(0.5)


def sleep_until(ops: Any, t: float) -> None:
    while (left := t - ops.now()) > 0:
        ops.sleep(min(left, 5.0))


def log_facts(lines: Sequence[str]) -> dict[str, Any]:
    tl = ss.startup_timeline(lines)
    last = next((x for x in reversed(lines) if x.strip().startswith("{")), None)
    return {"queries_started": tl["queries_started"], "refused": tl["refused"],
            "steps_done": [s["step"] for s in tl["steps"]],
            "stop_seen_during": ss.landed(tl), "handler_in_place": judge.handler_in_place(lines),
            "last_line": last[:400] if last else None}


def one_stop(stop: plan.Stop, ops: Any, before: ss.Snapshot) -> tuple[dict[str, Any],
                                                                     ss.Snapshot | None]:
    """Start the job, stop it at the drawn moment, read where the stop landed."""
    rec: dict[str, Any] = stop.to_json()
    started = ops.start()
    mem = ops.memory()
    rec.update(started_at=datetime.fromtimestamp(started, UTC).isoformat(), refused=[],
               not_started=None)
    if bad_env := ops.fault_env():
        raise Halt(f"the job runs with fault hooks: {bad_env}")
    target = started + stop.delay_s
    if stop.when == plan.RUNNING:
        ready, why = wait_started(ops, started)
        if ready is None:
            facts = log_facts(ops.logs(started))
            st = ops.state()
            rec.update(facts, not_started=why, landed=[plan.STARTUP], exit_code=st.get("ExitCode"),
                       oom_killed=bool(st.get("OOMKilled")), changed=[],
                       memory=mem.result(bool(st.get("OOMKilled"))))
            return rec, None
        rec["query_started_after_s"] = round(ready - started, 2)
        target = ready + stop.delay_s
    sleep_until(ops, target)
    st = ops.state()
    rec["running_before"] = bool(st.get("Running"))
    sent = ops.now()
    ops.signal(stop.signal)
    st = ops.state()
    if st.get("Running"):
        raise Halt(f"stop {stop.i}: the job still runs after {stop.signal}")
    finished = ss.docker_time(st.get("FinishedAt"))
    rec.update(log_facts(ops.logs(started)))
    rec.update(sent_after_start_s=round(sent - started, 2),
               stop_took_s=None if finished is None else round(finished - sent, 2),
               exit_code=st.get("ExitCode"), oom_killed=bool(st.get("OOMKilled")),
               memory=mem.result(bool(st.get("OOMKilled"))))
    try:
        snap = ops.snapshot()
        in_flight = snap.silver["P"] is not None and snap.silver["P"] != snap.silver["C"]
        cut = ops.cut(snap.silver["query_id"], snap.silver["P"] - 1) if in_flight else None
    except (DeltaLogError, OSError, ValueError) as exc:
        rec.update(unreadable=[repr(exc)], landed=[], changed=[])
        return rec, None
    rec.update(asdict(snap), changed=ss.changes(before, snap),
               landed=plan.landed(rec["queries_started"], snap.silver, snap.bronze),
               last_write=plan.last_write(snap.silver, snap.versions, cut),
               # P > C before this start too: this start was re-running the same batch
               rerun=before.silver["P"] == snap.silver["P"] != snap.silver["C"])
    return rec, snap


def describe(rec: Mapping[str, Any]) -> str:
    if rec.get("not_started"):
        return f"      stop {rec['i']:>2}: the start failed: {rec['not_started']}"
    when = (f"+{rec['sent_after_start_s']} s after the start" if rec["when"] == plan.STARTUP
            else f"{rec['delay_s']} s after 'query started'")
    s, b = rec.get("silver") or {}, rec.get("bronze") or {}
    return (f"      stop {rec['i']:>2}: {rec['signal']} {when}: exit {rec['exit_code']}, landed "
            f"in {' + '.join(rec['landed']) or '?'}; silver P/C/T {s.get('P')}/{s.get('C')}/"
            f"{s.get('T')} (last write {rec.get('last_write')}), bronze "
            f"{b.get('planned')}/{b.get('committed')}")


# --- the round --------------------------------------------------------------------------------

def sent_run(name: str, m: Manifest) -> judge.SentRun:
    if m.bad_data is not None:
        raise Halt(f"{m.path.name}: a bad-data run: some of its ids belong in the DLQ, so the "
                   "count of ids in silver and late does not apply")
    offsets = {p: (r.min, r.max) for p, r in (m.kafka_offsets or {}).items()}
    messages = m.events_delivered if m.messages_delivered is None else m.messages_delivered
    return judge.SentRun(name, m.event_ids, messages, offsets)


def wait_at_rest(ops: Any, what: str) -> float:
    """Until everything sent so far is through silver; seconds waited."""
    t0 = ops.now()
    while True:
        try:
            why = ops.not_at_rest()
        except (OSError, ValueError) as exc:         # a file changed while it was read
            why = [f"not readable yet: {exc!r}"]
        if not why:
            return round(ops.now() - t0, 1)
        if not ops.state().get("Running"):
            raise Halt(f"{what}: the job stopped on its own; {'; '.join(why)}")
        if ops.now() - t0 > REST_TIMEOUT_S:
            raise Halt(f"{what}: not at rest after {REST_TIMEOUT_S:.0f} s: {'; '.join(why)}")
        ops.sleep(2.0)


def graceful_stop(ops: Any, what: str) -> dict[str, Any]:
    ops.signal(plan.TERM)
    st = ops.state()
    out = {"exit_code": st.get("ExitCode"), "oom_killed": bool(st.get("OOMKilled"))}
    if st.get("Running") or out["exit_code"] != 0:
        raise Halt(f"{what}: the graceful stop ended with {out}")
    return out


def pair_phase1(rnd: plan.Round, ops: Any, ev: dict[str, Any]) -> GatedSend:
    """Round 2: the bad copies first, until the job has dead-lettered every one of them."""
    started = ops.start()
    ready, why = wait_started(ops, started)
    if ready is None:
        raise Halt(f"the start for the pair's first phase failed: {why}: "
                   f"{log_facts(ops.logs(started))['refused']}")
    gs = ops.gated_send(rnd.data_seed(1))
    try:
        info = gs.wait_phase1()
        wait_at_rest(ops, "pair, first phase")
        snap, t = ops.snapshot(), ops.pair_tables()
        q, b1 = snap.silver["query_id"], snap.silver["C"]
        ids = list(info["event_ids"])
        problems = vc.phase1_problems("bad_first", ids, q, b1, t["dlq"],
                                      vc.accepted_by_id(t["silver"], t["late"], ids))
        if problems:
            raise Halt("the pair's bad copies are not all in the DLQ: " + "; ".join(problems[:5]))
        ev["pair"] = {"messages_phase1": info["messages"], "ids": len(ids), "query_id": q,
                      "b1": b1}
        graceful_stop(ops, "after the pair's first phase")
    except BaseException:
        gs.kill()
        raise
    say(f"      pair: {info['messages']} bad copies dead-lettered by batch {b1}; job stopped")
    return gs


def judge_pair(m: Manifest, ops: Any, ev: dict[str, Any]) -> list[str]:
    """The pair run's own checks: every valid copy in silver, each resolves its DLQ entry
    once; and REPORTED: did a kill land in a batch that held valid copies?"""
    copies = [c.event_id for c in m.bad_copy_entries]
    t, pair = ops.pair_tables(), ev["pair"]
    acc = vc.accepted_by_id(t["silver"], t["late"], copies)
    problems, facts = vc.run_problems("bad_first", copies, pair["query_id"], pair["b1"],
                                      t["control"], t["dlq"], acc, t["resolutions"])
    if not copies:
        problems.append("the manifest lists no bad copies")
    if facts["resolved"]["silver"] != len(copies):
        problems.append(f"{facts['resolved']} of {len(copies)} valid copies resolved to "
                        "silver, expected all")
    batches = {r["silver_batch_id"] for rows in acc.values() for _, r in rows}
    pair["checks"] = facts
    pair["valid_copy_batches"] = sorted(batches)
    pair["killed_with_valid_copies"] = [
        {"stop": s["i"], "batch": s["silver"]["P"], "last_write": s["last_write"]}
        for s in ev["stops"] if "silver batch" in s["landed"] and s["silver"]["P"] in batches]
    return [f"pair: {x}" for x in problems]


def run_stops(rnd: plan.Round, ops: Any, ev: dict[str, Any], before: ss.Snapshot,
              send_before: Callable[[int], None]) -> ss.Snapshot:
    for stop in plan.draw(rnd):
        send_before(stop.i)
        rec, snap = one_stop(stop, ops, before)
        ev["stops"].append(rec)
        say(describe(rec))
        if problems := judge.stop_problems(rec):
            raise Halt(f"stop {stop.i}: " + "; ".join(problems))
        assert snap is not None
        before = snap
    return before


def last_start(ops: Any, ev: dict[str, Any], between: Callable[[], None]) -> None:
    """The start after the last stop: accepted, at rest again, then a graceful stop."""
    started = ops.start()
    mem = ops.memory()
    ready, why = wait_started(ops, started)
    rec: dict[str, Any] = {**log_facts(ops.logs(started)), "not_started": why}
    ev["last_start"] = rec
    if ready is None:
        rec["memory"] = mem.result(False)
        raise Halt("last start: " + "; ".join(judge.start_problems(rec)))
    between()
    rec["at_rest_after_s"] = wait_at_rest(ops, "after the last start")
    rec["memory"] = mem.result(False)
    ev["final_stop"] = graceful_stop(ops, "after the round")
    ev["not_idle"] = ops.not_at_rest()


def run_round(rnd: plan.Round, ops: Any, ev: dict[str, Any]) -> None:
    """One round; fills `ev`. Raises Halt at the first problem."""
    ev["planned_stops"] = plan.STOPS
    say("[1] preconditions")
    ev["pre"] = ops.preflight()
    if rnd.data == plan.SWITCH and (rules := ops.rules_version()) < plan.VERSION_2_RULES:
        raise Abort(EXIT_SETUP, f"the job has quality rules {rules}, which refuse event version 2: "
                                f"set QUALITY_RULES_VERSION={plan.VERSION_2_RULES}")
    before = ops.snapshot()
    ev["before"], ev["tables_before"] = asdict(before), ops.lake_state()
    sent: list[tuple[str, Manifest]] = []
    long_run = gs = None
    slots = None
    k = [1]                                                    # data seeds used so far

    def smoke_run() -> None:
        k[0] += 1
        sent.append((f"smoke-config run {k[0] - 1}",
                     ops.send(f"smoke-config run {k[0] - 1}", plan.SMOKE_CONFIG,
                              rnd.data_seed(k[0]))))

    def switch(i: int | None) -> None:
        """Round 7, the job down: version 1 is sent, version 2 begins."""
        nonlocal long_run
        assert long_run is not None
        sent.append(("version 1", long_run.finish()))
        k[0] += 1
        long_run = ops.background_send(plan.CHAOS_CONFIG, rnd.data_seed(k[0]), plan.VERSION_2)
        ev["version_2_from_stop"] = i
        say(f"      version 1 is sent, version 2 begins before start {i}, the job down")

    def send_before(i: int) -> None:
        nonlocal gs
        if rnd.data == plan.SWITCH and not sent and long_run and not long_run.running():
            switch(i)
        if slots is None:
            return
        if i == slots.pair:
            assert gs is not None
            gs.release()
            sent.append(("pair", checked(gs.finish())))
            gs = None
            say(f"      pair: the rest sent before start {i}, the job down")
        elif i in slots.smoke:
            smoke_run()

    try:
        if rnd.data == plan.PAIR:
            slots = plan.data_slots(plan.draw(rnd))
            ev["slots"] = asdict(slots)
            say("[2] the pair run's bad copies, the job running")
            gs = pair_phase1(rnd, ops, ev)
            before = ops.snapshot()
        else:
            extra = {plan.BACKFILL: plan.BACKFILL_ARGS, plan.SWITCH: plan.VERSION_1}.get(
                rnd.data, ())
            say(f"[2] the long run starts ({rnd.data})")
            long_run = ops.background_send(plan.CHAOS_CONFIG, rnd.data_seed(1), extra)
        say(f"[3] {plan.STOPS} stops")
        run_stops(rnd, ops, ev, before, send_before)
        ev["long_run_still_sending_at_last_stop"] = bool(long_run and long_run.running())
        if rnd.data == plan.SWITCH and not sent:
            raise Halt("version 1 was not sent before the last stop: no kill came after the switch")
        done = False

        def rest_of_data() -> None:
            nonlocal done
            if long_run is not None and not done:
                sent.append(("version 2" if rnd.data == plan.SWITCH else "long run",
                             long_run.finish()))
                smoke_run()
                done = True

        if long_run is not None and not long_run.running():
            rest_of_data()                                       # the job is down
        say("[4] the last start, until everything sent is through silver")
        last_start(ops, ev, rest_of_data)
    except GatedSendError as exc:
        raise Halt(f"pair: {exc}") from exc
    finally:
        if gs is not None:
            gs.kill()
        if long_run is not None and long_run.running():
            say("      waiting for the long run to end, so that its manifest is written")
            ev["long_run_manifest"] = finish_quietly(long_run)
    say("[5] judging: verify each run, count its ids without Spark, gold")
    judge_data(ops, ev, sent)


def finish_quietly(send: Any) -> str | None:
    try:
        return str(send.finish().path)
    except (Halt, ManifestError) as exc:
        return f"not usable: {exc}"


def judge_data(ops: Any, ev: dict[str, Any], sent: Sequence[tuple[str, Manifest]]
               ) -> judge.Tables:
    tables = ops.tables()
    ev["lake_problems"] = judge.lake_problems(tables)
    ev["runs"] = []
    for name, m in sent:
        counts = judge.count_run(sent_run(name, m), tables)
        code, report = ops.verify(m)
        rules = rule_verdicts(report)
        entry: dict[str, Any] = {
            "name": name, "manifest": str(m.path), "counts": counts, "verify_exit": code,
            "rules": rules, "not_checkable": judge.uncheckable(rules),
            "in_silver": (report.get("silver") or {}).get("silver_found_ids"),
            "in_late": (report.get("silver") or {}).get("late_found_ids")}
        if m.wire is not None and m.wire.format == "avro":
            entry["must_also"] = ["R16"]                         # the bytes against the tables
        if name == "pair":
            entry["must_also"] = [*entry.get("must_also", ()), "R15"]
            entry["own_problems"] = judge_pair(m, ops, ev)
        ev["runs"].append(entry)
        say(f"      {name}: {counts['found']}/{counts['expected']} ids, {counts['twice']} twice, "
            f"bronze {counts['bronze_rows']} rows for {counts['messages']} messages; verify "
            f"{rules.get('result')}, R4 {rules.get('R4')}, R5 {rules.get('R5')}")
        if code != 0:
            say(json.dumps(report, indent=1, default=str))
    ev["gold_problems"], ev["gold"] = ops.gold(sent[-1][1])
    ev["tables_after"] = ops.lake_state()
    return tables


# --- main -------------------------------------------------------------------------------------

def used_seeds(rnd: plan.Round) -> list[str]:
    return sorted(str(f) for k in range(1, 5)
                  for f in MANIFESTS.glob(f"run_*_seed{rnd.data_seed(k)}.json"))


def run_summary(r: Mapping[str, Any]) -> dict[str, Any]:
    return {"name": r["name"], "ids": [r["counts"]["found"], r["counts"]["expected"]],
            "rows": [r["counts"]["bronze_rows"], r["counts"]["messages"]],
            "verify": r["rules"].get("result"), "not_checkable": sorted(r["not_checkable"])}


def worst_memory(segments: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """The highest value of each memory line over the job's start-to-stop segments."""
    worst = {k: max((m[k] for m in segments if m.get(k) is not None), default=None)
             for k in ("container_peak_gib", "heap_peak_gib", "gc_share")}
    return {**worst, "over_thresholds": [x for m in segments
                                         for x in m.get("over_thresholds") or []]}


def summary_of(ev: Mapping[str, Any]) -> dict[str, Any]:
    """The SUMMARY line: one short entry per stop, one per run."""
    stops = [{"i": s["i"], "sig": s["signal"], "exit": s.get("exit_code"),
              "landed": s["landed"], "last_write": s.get("last_write"),
              "peak_gib": (s.get("memory") or {}).get("container_peak_gib"),
              "heap_gib": (s.get("memory") or {}).get("heap_peak_gib"),
              "gc": (s.get("memory") or {}).get("gc_share")} for s in ev["stops"]]
    runs = [run_summary(r) for r in ev.get("runs") or []]
    segments = [x.get("memory") or {} for x in (*ev["stops"], ev.get("last_start") or {})]
    return {"mode": "chaos", "round": ev["round"], "seed": ev["seed"], "stops": stops,
            "memory": worst_memory(segments),
            "runs": runs, "pair": ev.get("pair"), "coverage": plan.coverage(ev["stops"]),
            "gold": ev.get("gold"), "last_start_memory": (ev.get("last_start") or {}).get("memory"),
            "problems": ev["problems"]}


def play(rnd: plan.Round, ops: Any, ev: dict[str, Any],
         runner: Callable[..., None] | None = None,
         judging: Callable[[Mapping[str, Any]], list[str]] = judge.round_problems) -> int:
    """Run and judge one round (`runner`: run_round, or the broker round's); the exit code.
    The whole judge runs on the evidence, also after a halt, so what the SUMMARY says is
    what the evidence file holds."""
    try:
        (runner or run_round)(rnd, ops, ev)
    except Halt as exc:
        ev["halted"] = str(exc)
    except Abort as exc:
        if not ev["stops"] and "before" not in ev:
            raise                                              # it never began
        ev["halted"] = str(exc)
    except (CommandError, DeltaLogError, OSError, ValueError) as exc:
        ev["halted"] = repr(exc)
        ev["halt_traceback"] = traceback.format_exc()     # where it came from (S7.3)
    except KeyboardInterrupt:
        ev["halted"] = "interrupted"
    except Exception:  # noqa: BLE001 - a bug in this script: keep the evidence, never PASS
        ev["halted"] = "the harness crashed:\n" + traceback.format_exc()
    ev["problems"] = judging(ev)
    return EXIT_VERIFY if ev["problems"] else EXIT_PASS


def print_coverage(files: Sequence[Path]) -> int:
    stops, rounds = [], []
    for f in files:
        ev = json.loads(f.read_text(encoding="utf-8"))
        rounds.append(ev["round"])
        stops += ev["stops"]
    cov = plan.coverage(stops)
    say("COVERAGE " + json.dumps({"rounds": rounds, **cov, "round_4_needed": not cov["met"]}))
    return EXIT_PASS


def common_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--topic", default=os.environ.get("TOPIC_NAME", "game-events"))
    p.add_argument("--evidence-dir", type=Path, default=DATA / "e2e")


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--round", type=int, choices=sorted(plan.ROUNDS))
    p.add_argument("--dry-run", action="store_true", help="print the round's plan only")
    p.add_argument("--coverage", type=Path, nargs="+", metavar="EVIDENCE",
                   help="apply the coverage rule to these rounds' evidence files")
    common_args(p)
    a = p.parse_args(argv)
    if (a.round is None) == (a.coverage is None):
        p.error("give --round N or --coverage FILES")
    return a


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.coverage:
        return print_coverage(args.coverage)
    rnd = plan.ROUNDS[args.round]
    stops = plan.draw(rnd)
    say(f"chaos round {rnd.number}: seed {rnd.seed}, {rnd.data}")
    for s in stops:
        say(f"      stop {s.i:>2}: {s.signal} {s.delay_s:5.2f} s after "
            f"{'query started' if s.when == plan.RUNNING else 'the container started'}")
    if rnd.data == plan.PAIR:
        say(f"      sends, the job down: {plan.data_slots(stops)}")
    if args.dry_run:
        return EXIT_PASS
    return run_and_report(rnd, Ops, args, run_round, judge.round_problems, summary_of)


def run_and_report(rnd: plan.Round, make_ops: Callable[[str], Any], args: argparse.Namespace,
                   runner: Callable[..., None],
                   judging: Callable[[Mapping[str, Any]], list[str]],
                   summary: Callable[[Mapping[str, Any]], dict[str, Any]]) -> int:
    """One round with its NMT sampler, evidence file and SUMMARY line; the exit code."""
    if used := used_seeds(rnd):
        say(f"REFUSED: round {rnd.number} was run before (a round runs once): {used}")
        return EXIT_SETUP
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    ev: dict[str, Any] = {"mode": "chaos", "round": rnd.number, "seed": rnd.seed, "started": stamp,
                          "data": rnd.data, "nmt_on": os.environ.get("SPARK_NMT") == "summary",
                          "stops": []}
    t0, wall0 = time.monotonic(), time.time()
    stop_file = Path(tempfile.mkdtemp(prefix="chaos_nmt_")) / "stop"
    native = nmt.Child(stop_file, [SPARK_CONTAINER], max_seconds=7200)
    ops = make_ops(args.topic)
    try:
        code = play(rnd, ops, ev, runner, judging)
    except Abort as exc:
        say(f"\nFAIL (exit {exc.code}): {exc}")
        ev.update(halted=str(exc), problems=[str(exc)])
        code = EXIT_SETUP
    finally:
        stop_file.touch()
        native_memory = native.result()
    ev["nmt"] = native_memory
    ev["total_s"] = round(time.monotonic() - t0, 1)
    # REPORTED: the laptop slept during the round. WSL stands still then, and afterwards its
    # wall clock is that much ahead of its monotonic one (D4.8).
    ev["clock_jump_s"] = round(time.time() - wall0 - ev["total_s"], 1)
    if "before" in ev and container_state(SPARK_CONTAINER).running:      # else not ours
        say("      the job is running after a halt; stopping it gracefully")
        ops.signal(plan.TERM)
    ev["kafka"] = container_state(KAFKA_CONTAINER).describe(datetime.now(UTC))
    ev["exit_code"] = code
    args.evidence_dir.mkdir(parents=True, exist_ok=True)
    path = args.evidence_dir / f"chaos_{stamp}_R{rnd.number}.json"
    path.write_text(json.dumps(ev, indent=1, default=str) + "\n", encoding="utf-8")
    for x in ev["problems"]:
        say(f"STOP: {x}")
    out = summary(ev)
    out.update(result="PASS" if code == 0 else "FAIL", exit_code=code, evidence=str(path),
               total_s=ev["total_s"], clock_jump_s=ev["clock_jump_s"], halted=ev.get("halted"),
               nmt=nmt.without_series(native_memory))
    say(f"SUMMARY {json.dumps(out, separators=(',', ':'), default=str)}")
    return code


if __name__ == "__main__":
    sys.exit(main())
