"""make chaos-gate: the final gate's short chaos round (Phase 4 slice 8b, D4.9; plan section 14).

    make chaos-gate NMT=1                    round 6: 5 SIGKILLs of the job, 2 broker restarts
    python -m e2e.chaos_gate --dry-run       print its stops only

The round:
    1. preconditions as in the other rounds; a realtime run starts (late events, copies, shuffle)
    2. five times: start the job, SIGKILL it at the drawn moment (rounds 1-4's stop, D4.7)
    3. the job starts again and stays; the long run ends
    4. twice: stop the job at rest, send a small run, start the job, and `docker restart` the
       broker as soon as bronze has planned the batch with that backlog (round 5's stop, D4.8)
    5. until the lake is at rest; graceful stop; the judging of round 5 (also: every run read
       back from Kafka)

Whether a restart hit the read is counted in bronze's own table. One that came too late is
REPORTED as not exercised.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Mapping
from dataclasses import asdict
from functools import partial
from typing import Any

from common.manifest_reader import Manifest
from e2e import chaos, chaos_broker
from e2e import chaos_judge as judge
from e2e import chaos_plan as plan
from e2e.chaos import Halt, say
from e2e.docker_ops import container_state, run
from e2e.orchestrator import EXIT_PASS, KAFKA_CONTAINER
from streaming.start_guard import CheckpointState, read_checkpoint_state

POLL_S = 0.05            # bronze's batch takes 1-2 s from its plan to its commit (S8.1)


class GateOps(chaos_broker.BrokerOps):
    """BrokerOps, and bronze's checkpoint."""

    def bronze_batches(self) -> CheckpointState:
        return read_checkpoint_state(chaos.DATA / "checkpoints" / "bronze")


def wait_batch_planned(ops: Any, job: chaos_broker.Job, before: int | None) -> None:
    """Until bronze has planned a batch newer than `before`: from then on it reads it."""
    deadline = ops.now() + 2 * chaos.START_TIMEOUT_S
    next_look = 0.0
    while (now := ops.bronze_batches().last_planned) is None or (
            before is not None and now <= before):
        if ops.now() >= next_look:            # `docker inspect` takes longer than a poll
            job.watch()
            next_look = ops.now() + 2.0
        if ops.now() > deadline:
            raise Halt("bronze did not plan a batch for the backlog")
        ops.sleep(POLL_S)


def run_round(rnd: plan.Round, ops: Any, ev: dict[str, Any]) -> None:
    """Round 6; fills `ev`. Raises Halt at the first problem."""
    ev["planned_stops"] = rnd.stops
    say("[1] preconditions, then the long run starts")
    ev["pre"] = ops.preflight()
    before = ops.snapshot()
    ev["before"], ev["tables_before"] = asdict(before), ops.lake_state()
    sent: list[tuple[str, Manifest]] = []
    long_run = None
    ops.listen()
    try:
        long_run = ops.background_send(plan.CHAOS_CONFIG, rnd.data_seed(1), ())
        say(f"[2] {rnd.stops} SIGKILLs of the job")
        chaos.run_stops(rnd, ops, ev, before, lambda _i: None)
        ev["long_run_still_sending_at_last_stop"] = long_run.running()
        broker = ev["broker"] = {"stops": [], "job_starts": [],
                                 "planned_stops": len(plan.GATE_BROKER_STOPS)}
        job = chaos_broker.Job(ops, broker)
        job.start()
        say("[3] the job stays up until the long run has ended")
        while long_run.running():
            job.watch()
            ops.sleep(2.0)
        sent.append(("long run", long_run.finish()))
        say("[4] two broker restarts, each while the job reads a backlog")
        for n, stop in enumerate(plan.GATE_BROKER_STOPS, 2):
            job.ready()
            job.rest(f"before the backlog of broker stop {stop.i}")
            planned = ops.bronze_batches().last_planned
            sent.append(chaos_broker.backlog_stop(
                stop, rnd.data_seed(n), f"smoke-config run {n - 1}", ops, broker, job,
                partial(wait_batch_planned, ops, job, planned)))
        say("[5] until everything sent is through silver; graceful stop")
        job.ready()
        ev["at_rest_after_s"] = job.rest("after the last broker restart")
        ev["final_stop"] = job.stop("after the round")
        ev["not_idle"] = ops.not_at_rest()
    finally:
        ops.close()
        if long_run is not None and long_run.running():
            say("      waiting for the long run to end, so that its manifest is written")
            ev["long_run_manifest"] = chaos.finish_quietly(long_run)
    say("[6] judging: verify each run, read it back from Kafka, count ids, gold")
    chaos_broker.judge_runs(ops, ev, sent)


def summary_of(ev: Mapping[str, Any]) -> dict[str, Any]:
    """The SUMMARY line of round 6: rounds 1-4's, and the broker's part of round 5's."""
    broker = ev.get("broker") or {"stops": [], "job_starts": []}
    segments = [s.get("memory") or {} for s in (*ev["stops"], *broker["job_starts"])]
    out = chaos.summary_of(ev)
    out.update(mode="chaos-gate", broker=chaos_broker.broker_summary(broker),
               runs=chaos_broker.runs_summary(ev), memory=chaos.worst_memory(segments))
    return {k: v for k, v in out.items() if k not in ("pair", "last_start_memory")}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    p.add_argument("--dry-run", action="store_true", help="print the round's stops only")
    chaos.common_args(p)
    args = p.parse_args(argv)
    rnd = plan.GATE_ROUND
    say(f"chaos round {rnd.number}: seed {rnd.seed}, {rnd.data}")
    for s in plan.draw(rnd):
        say(f"      stop {s.i}: {s.signal} {s.delay_s:5.2f} s after "
            f"{'query started' if s.when == plan.RUNNING else 'the container started'}")
    for b in plan.GATE_BROKER_STOPS:
        say(f"      broker stop {b.i}: {b.how}, as soon as bronze has planned the backlog's batch")
    if args.dry_run:
        return EXIT_PASS
    try:
        return chaos.run_and_report(rnd, GateOps, args, run_round, judge.gate_round_problems,
                                    summary_of)
    finally:
        if not container_state(KAFKA_CONTAINER).running:
            say("      Kafka is down after the round; starting it")
            run(["docker", "start", KAFKA_CONTAINER], timeout=60)


if __name__ == "__main__":
    sys.exit(main())
