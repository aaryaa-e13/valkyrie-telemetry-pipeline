"""What no container can see: the laptop's side of the monitoring (plan of Phase 8, decision 3A).

    python -m monitoring.sampler            every 15 s, until SIGTERM (make monitor-up)
    python -m monitoring.sampler --once     one sample, to look at

It writes ONE file, `host.json` in ~/.local/state/valkyrie/monitoring, and nothing else. The
exporter reads it. The file carries its own time: a sampler that died leaves one that looks fine.

What should run is known from markers in ~/.local/state/valkyrie/expected: `make spark-up` writes
"yes" there, `make spark-stop` "no". A job that somebody stopped is no fault; one that ended is.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import signal
import subprocess
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

from common.logging_setup import setup_logging
from streaming import lease

log = logging.getLogger("monitoring.sampler")

STATE = Path.home() / ".local" / "state" / "valkyrie"
CONTAINERS = {"job": "valkyrie-spark", "postgres": "valkyrie-postgres", "kafka": "valkyrie-kafka"}
AIRFLOW_PARTS = ("api-server", "scheduler", "dag-processor")
SLICE = "valkyrie-airflow.slice"
LEASES = {"writer": "writer.lease", "gold": "gold.lease"}
# As `docker stats` counts it, and so as the line of 2.8 GiB was measured (D4.8): everything but
# the files' pages that were not used lately.
MEMORY = ("cd /sys/fs/cgroup; echo limit $(cat memory.max); echo current $(cat memory.current); "
          "awk '/^(anon|file|inactive_file) /' memory.stat")

Row = list[Any]                                     # [[label, ...], number]
Numbers = dict[str, list[Row]]


def ask(cmd: Sequence[str], timeout: float = 10) -> str | None:
    """What the command prints; None if it fails or takes too long."""
    try:
        done = subprocess.run(list(cmd), capture_output=True, text=True, timeout=timeout,
                              check=False)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return done.stdout if done.returncode == 0 else None


def containers() -> Numbers:
    """Which of ours run, their memory, and whether the kernel ended one for it."""
    seen = ask(["docker", "ps", "-a", "--filter", "name=^valkyrie-", "--format",
                "{{.Names}} {{.State}}"])
    if seen is None:
        raise RuntimeError("docker does not answer")
    states = dict(line.split() for line in seen.splitlines())
    out: Numbers = {"up": [[[what], int(states.get(name) == "running")]
                           for what, name in CONTAINERS.items()],
                    "container_memory_bytes": [], "container_oom_killed": []}
    for name, state in sorted(states.items()):
        if state == "running":
            for kind, number in memory(ask(["docker", "exec", name, "sh", "-c", MEMORY])).items():
                out["container_memory_bytes"].append([[name, kind], number])
    if states:
        killed = ask(["docker", "inspect", "-f", "{{.Name}} {{.State.OOMKilled}}", *states]) or ""
        out["container_oom_killed"] = [[[n.lstrip("/")], int(k == "true")]
                                       for n, k in map(str.split, killed.splitlines())]
    return out


def memory(text: str | None) -> dict[str, int]:
    """anon, file, used and limit; what the container did not say is left out ("max": no limit)."""
    found = {k: int(v) for k, _, v in (x.partition(" ") for x in (text or "").splitlines())
             if v.isdigit()}
    current, unused = found.pop("current", None), found.pop("inactive_file", None)
    if current is not None and unused is not None:
        found["used"] = max(0, current - unused)
    return found


def airflow(port: int) -> Numbers:
    """Its page's own word on each part, without a login. Silence means: none of them is well."""
    said: dict[str, Any] = {}
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/v2/monitor/health",
                                    timeout=5) as page:
            answer = json.load(page)
            said = {"scheduler": answer["scheduler"]["status"],
                    "dag-processor": answer["dag_processor"]["status"], "api-server": "healthy"}
    except (OSError, ValueError, KeyError, TypeError):
        pass
    well = {part: int(said.get(part) == "healthy") for part in AIRFLOW_PARTS}
    out: Numbers = {"up": [[["airflow"], int(all(well.values()))]],
                    "airflow_healthy": [[[p], n] for p, n in well.items()]}
    restarts = {p: ask(["systemctl", "--user", "show", f"valkyrie-airflow-{p}", "-P", "NRestarts"])
                for p in AIRFLOW_PARTS}
    out["airflow_restarts"] = [[[p], int(n)] for p, n in restarts.items()
                               if n and n.strip().isdigit()]
    used = (ask(["systemctl", "--user", "show", SLICE, "-P", "MemoryCurrent"]) or "").strip()
    if used.isdigit():
        out["airflow_memory_bytes"] = [[[], int(used)]]
    return out


def leases(control: Path, now: float) -> Numbers:
    out: Numbers = {"lease_age_seconds": [], "lease_owner_alive": []}
    for name, file in LEASES.items():
        held = lease.read(control / file)
        if held is None:
            continue
        try:
            since = datetime.fromisoformat(held.started_at).timestamp()
        except ValueError:                          # not readable: then the file's own time
            since = (control / file).stat().st_mtime
        out["lease_age_seconds"].append([[name], now - since])
        out["lease_owner_alive"].append([[name], int(lease.owner_alive(held))])
    return out


def markers(folder: Path) -> Numbers:
    """A marker that was never written means that nobody started it."""
    def wanted(what: str) -> bool:
        file = folder / what
        return file.exists() and file.read_text(encoding="utf-8").strip() == "yes"
    return {"expected": [[[what], int(wanted(what))] for what in ("job", "postgres", "airflow")]}


def disks(paths: dict[str, str]) -> Numbers:
    return {"disk_free_bytes": [[[n], shutil.disk_usage(p).free]
                                for n, p in paths.items() if Path(p).exists()]}


def verdict(file: Path, now: float) -> Numbers:
    """`make verify` leaves its exit code there: 0 passed, 1 failed. No file: never asked."""
    if not file.exists():
        return {}
    last = json.loads(file.read_text(encoding="utf-8"))
    return {"verify_passed": [[[], int(last["exit"] == 0)]],
            "verify_age_seconds": [[[], now - float(last["at"])]]}


def sample(state: Path, data: Path, port: int, now: float) -> dict[str, Any]:
    """All parts. One that fails is left out and named, so that its number is missing, not wrong."""
    parts: dict[str, Callable[[], Numbers]] = {
        "containers": containers, "airflow": lambda: airflow(port),
        "leases": lambda: leases(data / "lake" / "_control", now),
        "markers": lambda: markers(state / "expected"),
        "disks": lambda: disks({"c": "/mnt/c", "wsl": str(data)}),
        "verdict": lambda: verdict(state / "verify.json", now)}
    numbers: Numbers = {}
    failed: dict[str, str] = {}
    for name, part in parts.items():
        try:
            for metric, rows in part().items():
                numbers.setdefault(metric, []).extend(rows)
        except Exception as exc:  # noqa: BLE001  one part must never silence the others
            failed[name] = f"{type(exc).__name__}: {exc}"
    return {"at": now, "numbers": numbers, "failed": failed}


def write(file: Path, content: dict[str, Any]) -> None:
    """Whole or not at all: the exporter may read at any moment."""
    file.parent.mkdir(parents=True, exist_ok=True)
    new = file.with_name(f".{file.name}.new")
    new.write_text(json.dumps(content) + "\n", encoding="utf-8")
    os.replace(new, file)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Sample the laptop's side for Prometheus")
    p.add_argument("--once", action="store_true", help="print one sample and write nothing")
    p.add_argument("--every", type=float, default=15.0)
    p.add_argument("--data", type=Path, default=Path("data"))
    p.add_argument("--state", type=Path, default=STATE)
    p.add_argument("--airflow-port", type=int,
                   default=int(os.environ.get("VALKYRIE_AIRFLOW_PORT") or 8080))
    a = p.parse_args(argv)
    if a.once:
        print(json.dumps(sample(a.state, a.data, a.airflow_port, time.time()), indent=1))
        return 0
    setup_logging(os.environ.get("LOG_LEVEL", "INFO"), "sampler")
    ends = threading.Event()
    for name in (signal.SIGTERM, signal.SIGINT):
        signal.signal(name, lambda *_: ends.set())
    said: dict[str, str] = {}
    while not ends.is_set():
        begun = time.monotonic()
        now = sample(a.state, a.data, a.airflow_port, time.time())
        write(a.state / "monitoring" / "host.json", now)
        if now["failed"] != said:
            log.warning("parts that give no numbers", extra={"fields": now["failed"]})
            said = now["failed"]
        ends.wait(max(1.0, a.every - (time.monotonic() - begun)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
