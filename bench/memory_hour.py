"""One hour of steady work for two jobs side by side that differ in ONE setting (5.0b, D5.2).

    python -m bench.memory_hour prepare --lake ~/valkyrie/data      (once: two copies, one topic)
    python -m bench.memory_hour run --label r1 --job a:today: --job b:heap:SPARK_DRIVER_MEMORY=1280m

Both jobs read the same messages of one scratch topic at the same time, each into its own copy of
the real lake (an empty one would need less memory). So the difference between them is the setting,
not the hour. The load is that of the two hours of D8.5: config.soak.yaml, 2 small matches a minute.
It is sent as JSON, or as Avro with --format avro; then the registry must know the schemas before
the jobs start: make registry-up TOPIC=game-events-p5-memory REGISTRY_TOPIC=<a scratch topic>.

Every 15 s: what the dashboard calls "used" (memory without the files' pages that were not used
lately). Every 5 min: where it goes, if SPARK_NMT is on (e2e/nmt.py). At the end: how long the
batches took (the jobs' own logs), heap and garbage collection (Spark's page), and whether both read
all.

It touches neither the real lake (`prepare` only reads it) nor the topic game-events. The copies lie
on the real disk: files in /tmp are memory here, and would count as the job's.
"""

from __future__ import annotations

import argparse
import json
import shutil
import statistics
import subprocess
import sys
import time
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from e2e import memory_sampler, nmt
from e2e.docker_ops import COMPOSE, run
from e2e.smoke_recreate import BOOTSTRAP, JOB_ENV
from monitoring.sampler import MEMORY, memory

GIB = 1024**3
TOPIC, SCRATCH = "game-events-p5-memory", Path("scratch/p5-memory")
SAMPLE_S, NMT_EVERY = 15.0, 20
WARM_UP_S = 300.0                    # the JVM's start and the first batches are not steady work


def spread(values: Sequence[float]) -> dict[str, float] | None:
    if not values:
        return None
    v = sorted(values)
    return {"n": len(v), "median": round(statistics.median(v), 3),
            "p90": round(v[min(len(v) - 1, int(0.9 * len(v)))], 3), "max": round(v[-1], 3)}


def batches(log: Sequence[str], since: str) -> dict[str, Any]:
    """Seconds per batch that had rows, of each query, from the job's own log."""
    out: dict[str, list[float]] = {"bronze": [], "silver": []}
    for line in log:
        try:
            r = json.loads(line)
        except ValueError:
            continue
        if isinstance(r, dict) and r.get("msg") == "batch progress" and r["ts"] >= since:
            out[r["query"]].append(r["trigger_ms"] / 1000)
    return {q: spread(v) for q, v in out.items()}


def summary(samples: Sequence[tuple[float, int]], steady_from: float) -> dict[str, Any]:
    """The highest value counts from the start; the shares only steady work."""
    steady = [b for t, b in samples if t >= steady_from]
    top = max(samples, key=lambda s: s[1])
    return {"looks": len(samples), "highest_gib": round(top[1] / GIB, 3),
            "highest_after_min": round((top[0] - samples[0][0]) / 60, 1),
            "steady_median_gib": round(statistics.median(steady) / GIB, 3) if steady else None,
            "steady_share_over": {str(x): round(sum(b > x * GIB for b in steady) / len(steady), 3)
                                  for x in (2.6, 2.7, 2.8)} if steady else None}


# --- the outside world ----------------------------------------------------------------------------
def say(text: str) -> None:
    print(f"{datetime.now(UTC):%H:%M:%S} {text}", flush=True)


def docker(*args: str, timeout: float = 60) -> str:
    r = run(["docker", *args], timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(f"docker {' '.join(args)[:200]}: {r.stderr.strip()[-300:]}")
    return r.stdout + r.stderr


def prepare(lake: Path) -> int:
    """Two copies of the lake with silver's checkpoint; bronze's belongs to another topic."""
    from confluent_kafka.admin import AdminClient, NewTopic

    for name in ("a", "b"):
        to = Path("data") / SCRATCH / name
        to.mkdir(parents=True)                                    # refuses to write over an old one
        shutil.copytree(lake / "lake", to / "lake")
        shutil.copytree(lake / "checkpoints/silver", to / "checkpoints/silver")
        (to / "status").mkdir()
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    admin.create_topics([NewTopic(TOPIC, 6, 1)])[TOPIC].result(timeout=60)
    say(f"two copies under data/{SCRATCH}, topic {TOPIC}")
    return 0


def start(lake: str, name: str, settings: Mapping[str, str], port: int) -> None:
    folder, inside = Path("data") / SCRATCH / lake, f"/data/{SCRATCH.as_posix()}/{lake}"
    fresh = not (folder / JOB_ENV["BRONZE_CHECKPOINT_PATH"]).exists()
    env = {"TOPIC_NAME": TOPIC, "BRONZE_ALLOW_REBUILD": "1" if fresh else "0",
           **{k: f"{inside}/{rel}" for k, rel in JOB_ENV.items()}, **settings}
    r = run([*COMPOSE, "--profile", "spark", "run", "-d", "-T", "--no-deps", "--name", name,
             "--publish", f"127.0.0.1:{port}:4040",
             *(x for k, v in env.items() for x in ("-e", f"{k}={v}")), "spark"], timeout=120)
    if r.returncode != 0:
        raise RuntimeError(f"could not start {name}: {r.stderr.strip()[-300:]}")


def state(name: str) -> dict[str, Any]:
    return dict(json.loads(docker("inspect", "-f", "{{json .State}}", name)))


def ends(kind: str, lake: str) -> Any:
    """What this lake's bronze has read, and what the topic holds."""
    if kind == "read":
        file = Path("data") / SCRATCH / lake / JOB_ENV["STATUS_PATH"]
        return json.loads(file.read_text())["last_batch"]["end_offset"] if file.exists() else None
    text = docker("exec", "valkyrie-kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
                  "--bootstrap-server", "kafka:29092", "--topic", TOPIC, "--time", "-1")
    return {p: int(o) for t, p, o in (x.split(":") for x in text.split() if x.count(":") == 2)
            if t == TOPIC}


def hour(label: str, jobs: Sequence[tuple[str, str, dict[str, str]]], minutes: float, seed: int,
         fmt: str = "json") -> dict[str, Any]:
    out = Path("data/e2e") / f"memory_{label}_{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    out.mkdir(parents=True)
    names = {lake: f"valkyrie-mem-{lake}" for lake, _, _ in jobs}
    samples: dict[str, list[tuple[float, int]]] = {lake: [] for lake in names}
    found = {lake: nmt.ContainerNmt(n) for lake, n in names.items()}
    result: dict[str, Any] = {"label": label, "minutes": minutes, "seed": seed, "format": fmt,
                              "jobs": {}}
    sim: subprocess.Popen[bytes] | None = None
    began = time.time()
    since = datetime.fromtimestamp(began + WARM_UP_S, UTC).isoformat(timespec="milliseconds")
    try:
        for i, (lake, what, settings) in enumerate(jobs):
            start(lake, names[lake], settings, 4141 + i)
            say(f"{names[lake]} started: {what} {settings}")
        with (out / "simulator.txt").open("w") as log:
            sim = subprocess.Popen(
                [sys.executable, "-m", "simulator.main", "--config", "simulator/config.soak.yaml",
                 "--seed", str(seed), "--matches", str(max(2, int(minutes * 2))), "--pace",
                 "realtime", "--format", fmt, "--topic", TOPIC, "--manifest-dir", str(out)],
                stdout=log, stderr=subprocess.STDOUT)
        turn = 0
        while time.time() < began + 60 * minutes:
            for lake, name in names.items():
                try:
                    now = memory(docker("exec", name, "sh", "-c", MEMORY))
                    samples[lake].append((time.time(), now["used"]))
                    if turn % NMT_EVERY == NMT_EVERY - 1:
                        s = nmt.parse_sample(nmt.read(name) or "", f"{datetime.now(UTC):%H:%M:%S}")
                        found[lake].samples += [s] if s else []
                except (RuntimeError, KeyError, ValueError) as exc:
                    if not state(name)["Running"]:
                        raise RuntimeError(f"{name} ended: {state(name)}") from exc
            turn += 1
            if turn % 40 == 0:
                say("  " + ", ".join(f"{what} {samples[lake][-1][1] / GIB:.2f} GiB (highest "
                                     f"{max(b for _, b in samples[lake]) / GIB:.2f})"
                                     for lake, what, _ in jobs))
            time.sleep(max(0.0, began + turn * SAMPLE_S - time.time()))
        result["simulator_exit"] = sim.wait(timeout=600)
        end = time.time() + 180
        while time.time() < end and any(ends("read", lake) != {TOPIC: ends("topic", lake)}
                                        for lake in names):
            time.sleep(5)
        for i, (lake, what, settings) in enumerate(jobs):
            result["jobs"][what] = {
                "settings": settings, **summary(samples[lake], began + WARM_UP_S),
                "batch_seconds": batches(docker("logs", names[lake]).splitlines(), since),
                "spark_page": memory_sampler.jvm_metrics(f"http://127.0.0.1:{4141 + i}"),
                "read_everything": ends("read", lake) == {TOPIC: ends("topic", lake)},
                "nmt": {k: v for k, v in found[lake].to_json(series=False).items()
                        if k in ("samples_with_nmt", "errors", "max_committed_kb",
                                 "rest_kb_max", "at_max_anon", "last")}}
    finally:
        if sim is not None and sim.poll() is None:
            sim.terminate()
        for lake, name in names.items():
            r = run(["docker", "stop", "-t", "60", name], timeout=90)
            if r.returncode == 0:
                ended = state(name)
                (out / f"log_{lake}.txt").write_text(docker("logs", name))
                docker("rm", name)
                say(f"{name} stopped: exit {ended['ExitCode']}, OOM kill {ended['OOMKilled']}")
                result.setdefault("ended", {})[name] = [ended["ExitCode"], ended["OOMKilled"]]
        (out / "samples.json").write_text(json.dumps(samples) + "\n")
        (out / "result.json").write_text(json.dumps(result, indent=1) + "\n")
    say(f"written to {out}")
    return result


def job(text: str) -> tuple[str, str, dict[str, str]]:
    lake, what, settings = text.split(":", 2)
    return lake, what, dict(s.split("=", 1) for s in settings.split(",") if s)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    sub = p.add_subparsers(dest="step", required=True)
    sub.add_parser("prepare").add_argument("--lake", type=Path, required=True)
    r = sub.add_parser("run")
    r.add_argument("--label", required=True)
    r.add_argument("--job", type=job, action="append", required=True,
                   help="<copy a or b>:<name>:<SETTING=value,...>")
    r.add_argument("--minutes", type=float, default=60)
    r.add_argument("--seed", type=int, required=True)
    r.add_argument("--format", choices=("json", "avro"), default="json")
    a = p.parse_args(argv)
    if a.step == "prepare":
        return prepare(a.lake)
    result = hour(a.label, a.job, a.minutes, a.seed, a.format)
    for what, j in result["jobs"].items():
        print(f"{what:12} highest {j['highest_gib']} GiB, median {j['steady_median_gib']}, share "
              f"over {j['steady_share_over']}, silver {j['batch_seconds']['silver']}, bronze "
              f"{j['batch_seconds']['bronze']}, read all {j['read_everything']}")
    return 0 if all(e == [0, False] for e in result["ended"].values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
