"""`make gold`: the laptop wrapper around streaming.gold (slice 4 plan 4.2, D3.9).

Order (each refusal is exit 2 with a message; a refusal writes nothing):
    1. take data/lake/_control/gold.lease (O_EXCL) with a fresh token; if it exists,
       refuse and print who holds it (two gold runs could both pick run n + 1);
    2. refuse if the writer lease exists (a replay is running or crashed; Q1 A); the gold
       lease taken in step 1 is removed again;
    3. run streaming.gold in the spark-gold container (./data read-only);
    4. exit 0 (ran, resumed or up to date) or exit 2 (the job refused before any write):
       remove the gold lease. Any other exit keeps it: the next `make gold` refuses
       until the operator runs `make gold-unlock CONFIRM=1` (never without the owner's
       OK); a crashed run is then resumed at its own cut.

The job itself refuses while a replay is incomplete, on unordered cuts, and on S/L
overlap. Prints one `GOLD {json}` line (the token, the job's exit code and its `gold ...`
log fields). Exit code: the job's, or 2 for a wrapper refusal.

    .venv/bin/python -m e2e.gold_run
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from streaming import lease

EXIT_OK, EXIT_REFUSED = 0, 2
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
    gold_exit: int | None = None
    gold: dict[str, Any] | None = None
    refused: str | None = None
    exit_code: int = EXIT_OK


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


def run(run_gold: Callable[[str], tuple[int, str]], paths: Paths,
        token: str | None = None) -> Report:
    """Steps 1-4 (module docstring)."""
    rep = Report(token or new_token())
    try:
        lease.acquire(paths.gold_lease, rep.token)
    except lease.LeaseHeldError:
        held = lease.read(paths.gold_lease)
        rep.refused = (f"gold lease {paths.gold_lease} held by "
                       f"{held.describe() if held else '<vanished>'}: another gold run is "
                       "running, or one crashed (make gold-unlock CONFIRM=1, with the "
                       "owner's OK)")
        rep.exit_code = EXIT_REFUSED
        return rep
    rep.lease = "held"
    writer = lease.read(paths.writer_lease)
    if writer is not None:
        lease.release(paths.gold_lease, rep.token)
        rep.lease = "released"
        rep.refused = (f"writer lease held by {writer.holder} ({paths.writer_lease}): a "
                       "replay is running or crashed; finish it, then make gold")
        rep.exit_code = EXIT_REFUSED
        return rep
    code, output = run_gold(rep.token)
    rep.gold_exit = code
    rep.gold = gold_log_fields(output)
    rep.exit_code = code
    if code in (EXIT_OK, EXIT_REFUSED):
        lease.release(paths.gold_lease, rep.token)
        rep.lease = "released"
    else:
        rep.lease = "kept (gold failed: make gold-unlock CONFIRM=1 with the owner's OK)"
    return rep


def docker_run_gold(token: str) -> tuple[int, str]:
    from e2e import docker_ops as d

    r = d.run_gold_job(token)
    out = r.stdout + r.stderr
    sys.stderr.write(out)
    return r.returncode, out


def unlock(paths: Paths, confirm: bool) -> int:
    """`make gold-unlock CONFIRM=1`: delete a stale gold lease (WARNING; owner's OK)."""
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
    rep = run(docker_run_gold, paths)
    print("GOLD " + json.dumps(asdict(rep), sort_keys=True, default=str))
    return rep.exit_code


if __name__ == "__main__":
    sys.exit(main())
