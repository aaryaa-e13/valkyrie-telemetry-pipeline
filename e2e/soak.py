"""Two hours at normal pace with three kills, and then the SLOs: met or missed (Phase 8, D8.5).

    make soak           (the job and the monitoring run since 10 min; mains power; nothing else)

One simulator run sends events at their own time. At three moments, drawn from the seed before the
start, the job gets SIGKILL and is started again at once, as in the chaos rounds. A person would be
slower: the alert alone needs over a minute. So "Fresh" is the design's number, not an operator's.

The targets stand in TARGETS and are fixed. A miss is a result: exit 0, and the table says MISSED.
Exit 1: the run itself broke (an unproven kill, an OOM kill, a simulator error, no numbers).
"Correct" is not judged here: only `make verify` can do that, with this run's manifest.
"""

from __future__ import annotations

import argparse
import json
import random
import subprocess
import sys
import time
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from e2e.smoke_alerts import NotStarted, Prometheus, inspect, killed, make, say

GIB = 1024**3
# Written down on 2026-12-22, before anything was measured (the plan's section 7).
TARGETS = {"fresh_share": 0.99, "recovered_within_s": 180.0, "recovered_share": 0.95,
           "refused_rows": 0, "job_memory_bytes": 2.8 * GIB, "released_within_s": 1800.0}
FIRST_MIN, LAST_MIN, APART_MIN = 15, 105, 20
WAITING, JOB = "valkyrie_oldest_waiting_seconds", 'valkyrie_up{what="job"}'
MEMORY = 'valkyrie_container_memory_bytes{name="valkyrie-spark",kind="used"}'


def kill_minutes(seed: int, kills: int = 3) -> list[float]:
    """Seeded moments, at least 20 minutes apart, so that each recovery is judged alone."""
    rng = random.Random(seed)
    while True:
        found = sorted(round(rng.uniform(FIRST_MIN, LAST_MIN), 1) for _ in range(kills))
        if all(b - a >= APART_MIN for a, b in zip(found, found[1:], strict=False)):
            return found


def recovery(samples: Sequence[tuple[float, float | None]], started: float) -> float | None:
    """Seconds from the restart until the first answer that nothing waits. It has to come from
    after the job read something again: right after the restart the number may still be old."""
    behind = False
    for at, waiting in samples:
        if at < started:
            continue
        behind = behind or waiting is None or waiting > 0
        if behind and waiting == 0:
            return round(at - started, 1)
    return None


def judge(m: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Each promise, what was measured, and whether it was kept."""
    t = TARGETS
    times = m["recovered_after_s"]
    fast = [s for s in times if s is not None and s <= t["recovered_within_s"]]
    share = len(fast) / len(times) if times else None

    def line(target: str, measured: Any, kept: bool | None) -> dict[str, Any]:
        return {"target": target, "measured": measured,
                "result": "NOT MEASURED" if kept is None else "met" if kept else "MISSED"}
    fresh, memory, released = m["fresh_share"], m["job_memory_peak"], m["unreleased_peak_s"]
    return {
        "Fresh": line("no message waits over 120 s in 99 % of the time", fresh,
                      None if fresh is None else fresh >= t["fresh_share"]),
        "Recovers": line("nothing waits 180 s after the restart, in 95 % of the kills", times,
                         None if share is None else share >= t["recovered_share"]),
        "Clean": line("0 refused rows, because the data is valid", m["refused_rows"],
                      m["refused_rows"] == t["refused_rows"]),
        "Within memory": line("the job stays under 2.8 GiB",
                              None if memory is None else round(memory / GIB, 3),
                              None if memory is None else memory < t["job_memory_bytes"]),
        "Released": line("a gold run is released within 30 min, while Postgres should run",
                         released, None if released is None else
                         released <= t["released_within_s"])}


def series(prom: Prometheus, question: str, since: float, until: float
           ) -> list[tuple[float, float]]:
    rows = prom._get("query_range", query=question, start=since, end=until, step=15)
    return [(float(t), float(v)) for r in rows for t, v in r["values"]]


def measure(prom: Prometheus, since: float, until: float, restarts: Sequence[float],
            refused: float) -> dict[str, Any]:
    fresh = [v for _, v in series(prom, "valkyrie:fresh", since, until)]
    waiting = dict(series(prom, WAITING, since, until))
    stamps = [since + 15 * i for i in range(int((until - since) / 15) + 1)]
    # A moment without a number counts as waiting. Stamps are those of the question, so they fit.
    grid = [(t, waiting.get(round(t, 3))) for t in stamps]
    memory = [v for _, v in series(prom, MEMORY, since, until)]
    unreleased = [v for _, v in series(prom, "valkyrie_warehouse_unreleased_seconds", since,
                                       until)]
    return {"minutes": round((until - since) / 60, 1), "moments_asked": len(stamps),
            "moments_with_a_number": sum(v is not None for _, v in grid),
            "fresh_share": round(sum(fresh) / len(fresh), 4) if fresh else None,
            "moments_not_fresh": sum(v == 0 for v in fresh),
            "longest_wait_s": max(waiting.values(), default=None),
            "recovered_after_s": [recovery(grid, r) for r in restarts],
            "refused_rows": refused, "job_memory_peak": max(memory, default=None),
            "unreleased_peak_s": round(max(unreleased), 1) if unreleased else None,
            "alerts": sorted(prom.fired(since, until))}


def refused_rows(prom: Prometheus) -> float:
    found = prom.number('valkyrie_rows_total{outcome="rejected"}')
    if found is None:
        raise NotStarted("the exporter does not say how many rows were refused")
    return found


def play(seed: int, minutes: float, out: Path) -> dict[str, Any]:
    prom = Prometheus()
    if prom.up_for() < 600 or not prom.number(JOB) or prom.active_lately(600):
        raise NotStarted("the monitoring and the job must run since 10 minutes, without an alert")
    kills = [m * minutes / 120 for m in kill_minutes(seed)]
    before = refused_rows(prom)
    since = float(round(time.time()))
    say(f"{minutes:.0f} minutes, seed {seed}, kills at minute {[round(k, 1) for k in kills]}")
    record: dict[str, Any] = {"seed": seed, "begun": datetime.fromtimestamp(since, UTC).isoformat(),
                              "kill_minutes": kills, "kills": []}
    with (out / "simulator.txt").open("w") as log:
        matches = max(2, int(minutes * 2))
        sim = subprocess.Popen(
            [sys.executable, "-m", "simulator.main", "--config", "simulator/config.soak.yaml",
             "--seed", str(seed), "--matches", str(matches), "--pace", "realtime"],
            stdout=log, stderr=subprocess.STDOUT)
        try:
            restarts = []
            for k in kills:
                time.sleep(max(0.0, since + 60 * k - time.time()))
                if inspect("valkyrie-spark")["OOMKilled"]:
                    raise RuntimeError("the job was ended for its memory")
                proof = killed("valkyrie-spark")
                restarts.append(time.time())
                make("spark-up")
                record["kills"].append({**proof, "up_took_s": round(time.time() - restarts[-1], 1)})
                say(f"  killed and started again: {json.dumps(record['kills'][-1])}")
            code = sim.wait(timeout=60 * minutes + 600)
        finally:
            if sim.poll() is None:
                sim.terminate()
    if code != 0:
        raise RuntimeError(f"the simulator ended with {code}")
    end = time.time() + 300
    while prom.number(WAITING) != 0 and time.time() < end:
        time.sleep(5)
    time.sleep(30)                                         # one more scrape and evaluation
    if inspect("valkyrie-spark")["OOMKilled"]:
        raise RuntimeError("the job was ended for its memory")
    until = since + 15 * ((time.time() - since) // 15)
    record["measured"] = measure(prom, since, until, restarts, refused_rows(prom) - before)
    record["promises"] = judge(record["measured"])
    return record


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Two hours with three kills, then the SLOs")
    p.add_argument("--seed", type=int, default=8500)
    p.add_argument("--minutes", type=float, default=120)
    a = p.parse_args(argv)
    out = Path("data/e2e") / f"soak_{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    out.mkdir(parents=True)
    try:
        record = play(a.seed, a.minutes, out)
    except NotStarted as exc:
        print(f"soak: not started: {exc}", file=sys.stderr)
        return 1
    except (RuntimeError, OSError, subprocess.SubprocessError) as exc:
        print(f"soak: broke: {exc}", file=sys.stderr)
        return 1
    (out / "result.json").write_text(json.dumps(record, indent=1) + "\n", encoding="utf-8")
    for name, r in record["promises"].items():
        print(f"{name:14} {r['result']:12} measured {r['measured']}   promise: {r['target']}")
    print("SUMMARY " + json.dumps({k: record[k] for k in ("measured", "promises")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
