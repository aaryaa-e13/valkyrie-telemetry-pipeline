"""Sample every `valkyrie-*` container's cgroup v2 memory files until a stop file exists.

Slice 3 plan 2.4 / D3.8. About once per second, for each running container whose name
starts with `valkyrie-` (the job, kafka, spark-tools and spark-batch `run --rm`
containers, the simulator), one `docker exec` reads its own cgroup files:

    memory.current, memory.peak, memory.stat (anon), memory.swap.current,
    memory.swap.peak, memory.events (oom_kill)

The output is one `CGROUPS {json}` line: per container the maxima seen (bytes), the first
and last oom_kill counter, the limit (docker inspect), and the samples taken; plus the
laptop line: the largest sum of memory.current over all containers at one moment, and
the sum of per-container peaks (an upper bound). This module judges nothing: smoke-replay
and the report apply D3.8's lines (job: STOP lines; spark-tools/spark-batch: STOP only on
an OOM kill; the rest reported).

    python -m bench.cgroup_sampler --until-file /tmp/stop [--interval 1]
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

PREFIX = "valkyrie-"
GIB = 1024 ** 3
# One shell line, run inside each container: KEY=VALUE pairs (bytes / counters).
READ_CMD = (
    "cd /sys/fs/cgroup && echo current=$(cat memory.current) "
    "peak=$(cat memory.peak 2>/dev/null || echo -1) "
    "anon=$(awk '$1==\"anon\"{print $2}' memory.stat) "
    "swap_current=$(cat memory.swap.current 2>/dev/null || echo 0) "
    "swap_peak=$(cat memory.swap.peak 2>/dev/null || echo -1) "
    "oom_kill=$(awk '$1==\"oom_kill\"{print $2}' memory.events)")
FIELDS = ("current", "peak", "anon", "swap_current", "swap_peak", "oom_kill")


def parse(text: str) -> dict[str, int] | None:
    """`current=1 peak=2 ...` -> {name: int}; None if a field is missing or not a number."""
    out: dict[str, int] = {}
    for part in text.split():
        k, sep, v = part.partition("=")
        if sep and k in FIELDS:
            try:
                out[k] = int(v)
            except ValueError:
                return None
    return out if set(out) == set(FIELDS) else None


@dataclass
class Container:
    name: str
    limit_bytes: int | None = None
    samples: int = 0
    current_max: int = 0
    peak_max: int = -1               # memory.peak (since the cgroup was created)
    anon_max: int = 0
    swap_current_max: int = 0
    swap_peak_max: int = -1
    oom_kill_first: int | None = None
    oom_kill_last: int | None = None

    def add(self, s: Mapping[str, int]) -> None:
        self.samples += 1
        self.current_max = max(self.current_max, s["current"])
        self.peak_max = max(self.peak_max, s["peak"])
        self.anon_max = max(self.anon_max, s["anon"])
        self.swap_current_max = max(self.swap_current_max, s["swap_current"])
        self.swap_peak_max = max(self.swap_peak_max, s["swap_peak"])
        if self.oom_kill_first is None:
            self.oom_kill_first = s["oom_kill"]
        self.oom_kill_last = s["oom_kill"]

    @property
    def oom_kills(self) -> int:
        """OOM kills seen in this container's cgroup (its counter starts at 0 when the
        container starts, so the last value counts kills since its start)."""
        return int(self.oom_kill_last or 0)


@dataclass
class Report:
    containers: dict[str, Container] = field(default_factory=dict)
    ticks: int = 0
    laptop_sum_max: int = 0          # largest sum of memory.current at one moment
    laptop_sum_at: str | None = None
    errors: int = 0

    def tick(self, readings: Mapping[str, Mapping[str, int]], at: str) -> None:
        self.ticks += 1
        total = 0
        for name, s in readings.items():
            c = self.containers.setdefault(name, Container(name))
            c.add(s)
            total += s["current"]
        if readings and total > self.laptop_sum_max:
            self.laptop_sum_max, self.laptop_sum_at = total, at

    def to_json(self) -> dict[str, Any]:
        cs = {n: {**asdict(c), "oom_kills": c.oom_kills,
                  "peak_gib": round(max(c.peak_max, c.current_max) / GIB, 3),
                  "anon_gib": round(c.anon_max / GIB, 3)}
              for n, c in sorted(self.containers.items())}
        return {"ticks": self.ticks, "errors": self.errors, "containers": cs,
                "laptop_sum_max_gib": round(self.laptop_sum_max / GIB, 3),
                "laptop_sum_at": self.laptop_sum_at,
                "sum_of_peaks_gib": round(sum(max(c.peak_max, c.current_max)
                                              for c in self.containers.values()) / GIB, 3)}


def running(prefix: str = PREFIX) -> list[str]:
    r = subprocess.run(["docker", "ps", "--format", "{{.Names}}"], capture_output=True,
                       text=True, check=False, timeout=30)
    return sorted(n for n in r.stdout.split() if n.startswith(prefix))


def read(name: str) -> dict[str, int] | None:
    try:
        r = subprocess.run(["docker", "exec", name, "sh", "-c", READ_CMD],
                           capture_output=True, text=True, check=False, timeout=15)
    except subprocess.TimeoutExpired:
        return None
    return parse(r.stdout) if r.returncode == 0 else None


def limit(name: str) -> int | None:
    r = subprocess.run(["docker", "inspect", "-f", "{{.HostConfig.Memory}}", name],
                       capture_output=True, text=True, check=False, timeout=15)
    try:
        return int(r.stdout.strip()) or None
    except ValueError:
        return None


def sample_until(stop: Callable[[], bool], interval: float = 1.0,
                 names: Callable[[], Iterable[str]] = running,
                 reader: Callable[[str], dict[str, int] | None] = read,
                 limiter: Callable[[str], int | None] = limit,
                 sleep: Callable[[float], None] = time.sleep,
                 now: Callable[[], str] = lambda: time.strftime("%H:%M:%S", time.gmtime())
                 ) -> Report:
    rep = Report()
    while not stop():
        readings: dict[str, dict[str, int]] = {}
        for n in names():
            s = reader(n)
            if s is None:
                rep.errors += 1          # a container that just stopped, usually
                continue
            readings[n] = s
            if n not in rep.containers:
                rep.containers[n] = Container(n, limiter(n))
        rep.tick(readings, now())
        sleep(interval)
    return rep


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Sample valkyrie-* containers' cgroup memory")
    p.add_argument("--until-file", type=Path, required=True)
    p.add_argument("--interval", type=float, default=1.0)
    p.add_argument("--max-seconds", type=float, default=7200.0)
    a = p.parse_args(argv)
    t0 = time.monotonic()
    rep = sample_until(lambda: a.until_file.exists() or time.monotonic() - t0 > a.max_seconds,
                       a.interval)
    print("CGROUPS " + json.dumps(rep.to_json(), sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
