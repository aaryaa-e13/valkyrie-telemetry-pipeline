"""`make gold`: the laptop wrapper around streaming.gold (slice 4 plan 4.2, D3.9).

Order (each refusal is exit 2 with a message; a refusal writes nothing). A lease whose owner
is at work is no refusal but "busy", exit 1, because trying again helps (D7.2b). At work means:
its owner lives on this host, or its container runs. A lease that a crash left behind stays exit 2.
    1. take data/lake/_control/gold.lease (O_EXCL) with a fresh token. If it exists and its owner
       is dead on this host, stop the container of exactly that run, if it still works: nobody
       waits for it any more (D7.4b). Then take the lease over, but only when it is provably
       stale: its owner is dead on this host and no spark-gold container runs (D3.10,
       lease.take_over_stale: the stale file is renamed aside and kept, WARNING). Otherwise end,
       busy or refused, and print who holds it (two gold runs could both pick run n + 1);
    2. end if the writer lease exists: busy while its replay runs, refused if it crashed (Q1 A);
       the gold lease taken in step 1 is removed again;
    3. run streaming.gold in the spark-gold container (./data read-only);
    4. exit 0 (ran, resumed or up to date) or exit 2 (the job refused before any write):
       remove the gold lease. Any other exit keeps it: the next `make gold` takes it
       over by step 1's rule and resumes the crashed run at its own cut. `make
       gold-unlock CONFIRM=1` is only the operator's fallback (never without the
       owner's OK).

The job itself refuses while a replay is incomplete, on unordered cuts, and on S/L
overlap. Prints one `GOLD {json}` line (the token, the job's exit code and its `gold ...`
log fields). Exit code: the job's, or the wrapper's own 1 (busy) or 2 (refused).

    .venv/bin/python -m e2e.gold_run
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import sys
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from streaming import lease

EXIT_OK, EXIT_BUSY, EXIT_REFUSED = 0, 1, 2
GOLD_LEASE = "gold.lease"


@dataclass(frozen=True)
class Paths:
    control: Path = Path("data/lake/_control/silver_batches")

    @property
    def gold_lease(self) -> Path:
        return self.control.parent / GOLD_LEASE

    @property
    def writer_lease(self) -> Path:
        return lease.default_path(self.control)


@dataclass
class Report:
    token: str
    lease: str = "not taken"
    stopped: str | None = None                   # the dead run whose container still worked
    takeover: dict[str, Any] | None = None
    gold_exit: int | None = None
    gold: dict[str, Any] | None = None
    refused: str | None = None
    busy: str | None = None
    status: str = "done"                         # done | failed | busy | refused
    exit_code: int = EXIT_OK

    def end(self, status: str, why: str) -> Report:
        """The job did not run, or did not get far: busy or refused, and why."""
        self.status = status
        if status == "busy":
            self.busy, self.exit_code = why, EXIT_BUSY
        else:
            self.refused, self.exit_code = why, EXIT_REFUSED
        return self


def new_token(now: datetime | None = None) -> str:
    return f"gold-{(now or datetime.now(UTC)).strftime('%Y%m%dT%H%M%SZ')}-{os.getpid()}"


def gold_log_fields(output: str) -> dict[str, Any] | None:
    """The fields of the last `gold ...` log line (completed, resumed, up to date,
    refused, failed) in the job's output."""
    found = None
    for line in output.splitlines():
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        if isinstance(rec, dict) and str(rec.get("msg", "")).startswith("gold ") \
                and rec.get("msg") != "gold memory":
            found = rec
    return found


def at_work(held: lease.Lease, container_runs: Callable[[], bool] | None) -> bool:
    """Is the lease's owner surely at work? The file alone does not say it: a crash leaves it
    behind. What cannot be known (another host, an unreadable file) counts as no."""
    if held.host == socket.gethostname() and held.pid > 0 and lease.owner_alive(held):
        return True
    return container_runs is not None and container_runs()


def stop_what_a_dead_run_left(paths: Paths, stop_container: Callable[[str], bool]) -> str | None:
    """The gold lease names a run whose wrapper was killed: stop that run's container, and no other.
    Its token, or None if there was nothing to stop. The lease stays: the next run takes it over and
    resumes. A run that lives, or that nobody can see from here (another host), is left alone."""
    held = lease.read(paths.gold_lease)
    if held is None or held.host != socket.gethostname() or lease.owner_alive(held):
        return None
    if not stop_container(held.holder):
        return None
    print(f"WARNING: gold run {held.holder} is dead (pid {held.pid}), but its container still "
          "worked: stopped", file=sys.stderr)
    return held.holder


def run(run_gold: Callable[[str], tuple[int, str]], paths: Paths,
        token: str | None = None,
        gold_running: Callable[[], bool] | None = None,
        replay_running: Callable[[], bool] | None = None,
        stop_container: Callable[[str], bool] | None = None) -> Report:
    """Steps 1-4 (module docstring). `gold_running`, `replay_running`: is a spark-gold or
    spark-batch container running? None = unknown: a held lease is never taken over.
    `stop_container` stops the container of one gold run, by the run's token."""
    rep = Report(token or new_token())
    try:
        lease.acquire(paths.gold_lease, rep.token)
        rep.lease = "held"
    except lease.LeaseHeldError:
        if stop_container is not None:
            rep.stopped = stop_what_a_dead_run_left(paths, stop_container)
        held = lease.read(paths.gold_lease)
        try:
            if gold_running is None:
                raise lease.LeaseHeldError("whether spark-gold runs is unknown here")
            t = lease.take_over_stale(paths.gold_lease, rep.token,
                                      service_running=gold_running)
        except lease.LeaseError as exc:
            now = lease.read(paths.gold_lease)
            shown = now or held
            who = (f"gold lease {paths.gold_lease} held by "
                   f"{shown.describe() if shown else '<vanished>'}")
            if now is None or at_work(now, gold_running):         # None: it has ended just now
                return rep.end("busy", f"{who}: that run is at work ({exc})")
            return rep.end("refused", f"{who}, and it cannot be taken over ({exc}); make "
                           "gold-unlock CONFIRM=1 is the operator's fallback, only with the "
                           "owner's OK")
        rep.takeover = {"stale": asdict(t.stale), "kept_as": t.kept_as, "new": asdict(t.new)}
        rep.lease = "held (taken over)"
        print(f"WARNING: stale gold lease of {t.stale.holder} taken over (pid {t.stale.pid} "
              f"dead, no spark-gold container); kept as {t.kept_as}", file=sys.stderr)
    writer = lease.read(paths.writer_lease)
    if writer is not None:
        lease.release(paths.gold_lease, rep.token)
        rep.lease = "released"
        who = f"writer lease held by {writer.holder} ({paths.writer_lease})"
        if at_work(writer, replay_running):
            return rep.end("busy", f"{who}: a replay is running")
        return rep.end("refused", f"{who}: its replay crashed, or cannot be seen from here; "
                       "finish it, then make gold")
    code, output = run_gold(rep.token)
    rep.gold_exit = code
    rep.gold = gold_log_fields(output)
    rep.exit_code = code
    rep.status = {EXIT_OK: "done", EXIT_REFUSED: "refused"}.get(code, "failed")
    if code in (EXIT_OK, EXIT_REFUSED):
        lease.release(paths.gold_lease, rep.token)
        rep.lease = "released"
    else:
        rep.lease = "kept (gold failed: run make gold again; it takes a stale lease over)"
    if code == EXIT_REFUSED and (writer := lease.read(paths.writer_lease)) \
            and at_work(writer, replay_running):          # it began after the look in step 2
        return rep.end("busy", f"writer lease held by {writer.holder}: a replay is running")
    return rep


def docker_run_gold(token: str) -> tuple[int, str]:
    from e2e import docker_ops as d

    r = d.run_gold_job(token)
    out = r.stdout + r.stderr
    sys.stderr.write(out)
    return r.returncode, out


def docker_gold_running() -> bool:
    from e2e import docker_ops as d

    return d.service_running("spark-gold")


def docker_stop_container(token: str) -> bool:
    from e2e import docker_ops as d

    return d.stop_gold_job(token)


def docker_replay_running() -> bool:
    from e2e import docker_ops as d

    return d.service_running("spark-batch")


def unlock(paths: Paths, confirm: bool) -> int:
    """`make gold-unlock CONFIRM=1`: delete a stale gold lease (WARNING; owner's OK).
    Only a fallback: `make gold` takes a provably stale lease over by itself (D3.10)."""
    held = lease.read(paths.gold_lease)
    if held is None:
        print(f"no gold lease at {paths.gold_lease}")
        return EXIT_OK
    if not confirm:
        print(f"gold lease {paths.gold_lease} is held by {held.describe()}. To delete it: "
              "make gold-unlock CONFIRM=1 (only with the owner's OK)", file=sys.stderr)
        return EXIT_REFUSED
    lease.force_release(paths.gold_lease)
    print(f"WARNING: gold lease deleted by operator: {held.describe()}", file=sys.stderr)
    return EXIT_OK


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Recompute gold at the newest recorded cut")
    p.add_argument("--unlock", action="store_true",
                   help="operator action: delete the gold lease (needs --confirm)")
    p.add_argument("--confirm", action="store_true")
    a = p.parse_args(argv)
    paths = Paths()
    if a.unlock:
        return unlock(paths, a.confirm)
    rep = run(docker_run_gold, paths, gold_running=docker_gold_running,
              replay_running=docker_replay_running, stop_container=docker_stop_container)
    print("GOLD " + json.dumps(asdict(rep), sort_keys=True, default=str))
    return rep.exit_code


if __name__ == "__main__":
    sys.exit(main())
