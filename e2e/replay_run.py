"""`make replay`: the laptop wrapper around streaming.replay (slice 3 plan 3.3, D3.8).

Order (each refusal is exit 2 with a message; nothing is written by a refusal):
    1. refuse if the streaming job (container valkyrie-spark) is running;
    2. read the silver checkpoint (P, C, query id) and the control table's txn T for that
       query id, from the files on the laptop (stdlib, no Spark);
    3. P == C + 1 (a stop during a batch, D3.2 P3): SETTLE: start the job, wait until
       commits/P exists and P == C stays unchanged for 20 s, stop it gracefully, read
       again. At most 2 settles. Any other state with P != C or T != C: refuse;
    4. take the writer lease (O_EXCL; it names the replay id). If a lease of the SAME
       replay id exists (a crashed replay), take it over when it is provably stale: its
       pid is dead on this host and no spark-batch container runs (D3.10,
       lease.take_over_stale: the stale file is renamed aside and kept, WARNING). Any
       other lease: refuse;
    5. docker inspect again: a job started before step 4 is caught here; one started
       after it refuses at start-up because of the lease;
    6. read P, C, T again: P == C == T;
    7. run streaming.replay in the spark-batch container;
    8. remove the lease only if the replay exited 0 (completed or already completed).
       After a failure the lease stays: re-run the same replay id (step 4 takes it over;
       `make replay-unlock` is only the operator's fallback).

Prints one `REPLAY {json}` line (the states it saw, settles, the replay's exit code and
its `replay completed` log fields). Exit code: the replay's, or 2 for a wrapper refusal.

    .venv/bin/python -m e2e.replay_run --replay-id rp-1 --rules-version 2 --reasons bad_enum
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from common import delta_log
from streaming import lease
from streaming.start_guard import read_checkpoint_state

EXIT_OK, EXIT_REFUSED = 0, 2
JOB = "valkyrie-spark"
MAX_SETTLES = 2
STABLE_S = 20.0          # 2 triggers of 10 s with no new batch
SETTLE_TIMEOUT_S = 300.0


@dataclass(frozen=True)
class Paths:
    checkpoint: Path = Path("data/checkpoints/silver")
    control: Path = Path("data/lake/_control/silver_batches")

    @property
    def lease(self) -> Path:
        return lease.default_path(self.control)


@dataclass(frozen=True)
class State:
    query_id: str | None
    planned: int | None      # P
    committed: int | None    # C
    txn: int | None          # T
    txn_known: bool = True

    @property
    def quiescent(self) -> bool:
        return (self.txn_known and self.committed is not None
                and self.planned == self.committed == self.txn)

    @property
    def in_flight(self) -> bool:
        return (self.committed is not None and self.planned == self.committed + 1)


def read_state(paths: Paths) -> State:
    st = read_checkpoint_state(paths.checkpoint)
    txn, known = (None, True)
    if st.query_id:
        txn, known = delta_log.latest_txn_in_commits(paths.control, st.query_id)
        known = known or txn is not None
    return State(st.query_id, st.last_planned, st.last_committed, txn, known)


@dataclass
class Ops:
    """Everything the wrapper does to the outside world (faked in unit tests)."""

    job_running: Callable[[], bool]
    start_job: Callable[[], None]
    stop_job: Callable[[], None]
    read_state: Callable[[], State]
    run_replay: Callable[[str, int, Sequence[str]], tuple[int, str]]
    sleep: Callable[[float], None] = time.sleep
    monotonic: Callable[[], float] = time.monotonic
    batch_running: Callable[[], bool] = lambda: True     # unknown: never take a lease over


@dataclass
class Report:
    replay_id: str
    states: list[dict[str, Any]] = field(default_factory=list)
    settles: int = 0
    lease: str = "not taken"
    takeover: dict[str, Any] | None = None
    replay_exit: int | None = None
    replay: dict[str, Any] | None = None
    refused: str | None = None
    exit_code: int = EXIT_OK


class Refused(Exception):
    pass


def settle(ops: Ops, before: State) -> None:
    """Let the job finish batch P: start, wait for commits/P and 20 s with no new batch,
    then stop it gracefully."""
    target = before.planned
    ops.start_job()
    try:
        t0 = ops.monotonic()
        stable_since: float | None = None
        last: tuple[int | None, int | None] | None = None
        while True:
            if ops.monotonic() - t0 > SETTLE_TIMEOUT_S:
                raise Refused(f"settle: batch {target} not finished and idle within "
                              f"{SETTLE_TIMEOUT_S:.0f} s")
            if not ops.job_running():
                raise Refused("settle: the streaming job stopped on its own (start-up "
                              "refused? see `make spark-logs`)")
            s = ops.read_state()
            now = (s.planned, s.committed)
            done = (s.committed is not None and target is not None
                    and s.committed >= target and s.planned == s.committed)
            if done and now == last:
                stable_since = stable_since if stable_since is not None else ops.monotonic()
                if ops.monotonic() - stable_since >= STABLE_S:
                    return
            else:
                stable_since = ops.monotonic() if done else None
            last = now
            ops.sleep(2.0)
    finally:
        ops.stop_job()


def run(replay_id: str, rules_version: int, reasons: Sequence[str], ops: Ops,
        paths: Paths, before_replay: Callable[[], None] | None = None) -> Report:
    """Steps 1-8 (module docstring). `before_replay` runs while the lease is held, just
    before the replay job (smoke-replay's lease probe)."""
    rep = Report(replay_id)
    try:
        if ops.job_running():
            raise Refused(f"the streaming job ({JOB}) is running: stop it first "
                          "(make spark-stop); a replay needs the single writer (D2.4)")
        s = ops.read_state()
        rep.states.append(asdict(s))
        while not s.quiescent:
            if s.in_flight and rep.settles < MAX_SETTLES:
                rep.settles += 1
                settle(ops, s)
                s = ops.read_state()
                rep.states.append(asdict(s))
                continue
            raise Refused(f"silver checkpoint not quiescent: P {s.planned}, C {s.committed}, "
                          f"T {s.txn}{'' if s.txn_known else ' (unknown)'}; needs P == C == T"
                          + (f" (after {rep.settles} settles)" if rep.settles else ""))
        try:
            lease.acquire(paths.lease, replay_id)
            rep.lease = "held"
        except lease.LeaseHeldError as exc:
            held = lease.read(paths.lease)
            if held is None or held.holder != replay_id:
                raise Refused(str(exc)) from None
            try:
                t = lease.take_over_stale(paths.lease, replay_id, expect_holder=replay_id,
                                          service_running=ops.batch_running)
            except lease.LeaseError as exc2:
                raise Refused(f"{exc}; not taken over: {exc2}") from None
            rep.takeover = {"stale": asdict(t.stale), "kept_as": t.kept_as,
                            "new": asdict(t.new)}
            rep.lease = "held (taken over)"
            print(f"WARNING: stale writer lease of {replay_id} taken over (pid "
                  f"{t.stale.pid} dead, no spark-batch container); kept as {t.kept_as}",
                  file=sys.stderr)
        if ops.job_running():
            raise Refused(f"the streaming job ({JOB}) started while taking the lease: "
                          "lease kept; stop the job, then re-run the same replay id")
        s = ops.read_state()
        rep.states.append(asdict(s))
        if not s.quiescent:
            raise Refused(f"silver checkpoint changed after taking the lease: {s}; lease "
                          "kept")
        if before_replay is not None:
            before_replay()
        code, output = ops.run_replay(replay_id, rules_version, reasons)
        rep.replay_exit = code
        rep.replay = replay_log_fields(output)
        rep.exit_code = code
        if code == EXIT_OK:
            lease.release(paths.lease, replay_id)
            rep.lease = "released"
        else:
            rep.lease = "kept (replay failed: re-run the same replay id)"
    except Refused as exc:
        rep.refused = str(exc)
        rep.exit_code = EXIT_REFUSED
    return rep


def replay_log_fields(output: str) -> dict[str, Any] | None:
    """The fields of the last `replay completed` / `replay already completed` /
    `replay refused` / `replay failed` log line in the job's output."""
    found = None
    for line in output.splitlines():
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        if isinstance(rec, dict) and str(rec.get("msg", "")).startswith("replay "):
            found = rec
    return found


def docker_ops(paths: Paths) -> Ops:
    from e2e import docker_ops as d

    def running() -> bool:
        st = d.container_state(JOB)
        return st.exists and st.status == "running"

    def start() -> None:
        r = d.compose_up_spark()
        if r.returncode != 0:
            raise Refused(f"settle: could not start the job: {r.stderr.strip()[:300]}")

    def stop() -> None:
        r = d.compose_stop_spark()
        if r.returncode != 0:
            raise Refused(f"could not stop the job: {r.stderr.strip()[:300]}")

    def replay(rid: str, version: int, reasons: Sequence[str]) -> tuple[int, str]:
        r = d.run_replay_job(rid, version, reasons)
        out = r.stdout + r.stderr
        sys.stderr.write(out)
        return r.returncode, out

    return Ops(running, start, stop, lambda: read_state(paths), replay,
               batch_running=lambda: d.service_running("spark-batch"))


def unlock(paths: Paths, confirm: bool) -> int:
    """`make replay-unlock CONFIRM=1`: delete a stale lease (WARNING; owner's OK first).

    Only for a lease whose replay cannot be finished by re-running the same id (the
    re-run takes a provably stale lease over by itself, D3.10)."""
    held = lease.read(paths.lease)
    if held is None:
        print(f"no writer lease at {paths.lease}")
        return EXIT_OK
    if not confirm:
        print(f"writer lease {paths.lease} is held by {held.describe()}. Re-running the "
              "same replay id finishes a crashed replay. To delete the lease anyway: "
              "make replay-unlock CONFIRM=1", file=sys.stderr)
        return EXIT_REFUSED
    lease.force_release(paths.lease)
    print(f"WARNING: writer lease deleted by operator: {held.describe()}", file=sys.stderr)
    return EXIT_OK


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Replay open DLQ rows (the job must be stopped)")
    p.add_argument("--replay-id")
    p.add_argument("--rules-version", type=int)
    p.add_argument("--reasons", help="comma-separated hard reason codes")
    p.add_argument("--unlock", action="store_true",
                   help="operator action: delete the writer lease (needs --confirm)")
    p.add_argument("--confirm", action="store_true")
    a = p.parse_args(argv)
    paths = Paths()
    if a.unlock:
        return unlock(paths, a.confirm)
    if not (a.replay_id and a.rules_version is not None and a.reasons):
        p.error("--replay-id, --rules-version and --reasons are required")
    reasons = [r.strip() for r in a.reasons.split(",") if r.strip()]
    rep = run(a.replay_id, a.rules_version, reasons, docker_ops(paths), paths)
    print("REPLAY " + json.dumps(asdict(rep), sort_keys=True, default=str))
    return rep.exit_code


if __name__ == "__main__":
    sys.exit(main())
