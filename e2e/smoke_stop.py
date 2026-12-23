"""A stop during the job's start-up exits 0 (Phase 4 slice 4, D4.3): `make smoke-stop`.

Live sweep (default). The job is started, then stopped gracefully (`docker compose stop`,
what `make spark-stop` runs: SIGTERM, then up to the 60 s stop_grace_period) 2, 5, 10, 15,
20, 30, 40 and 50 s after its container started, one start per moment. After each stop:
    - exit code 0, no OOM kill;
    - the job logged "stop requested" (its handler saw the signal) and refused nothing;
    - nothing changed: the silver checkpoint's P, C and control txn T, the bronze
      checkpoint, and the version of each of the 10 tables (no new commit) are as before.
The sweep needs an idle lake (Kafka, bronze and silver caught up, no batch in flight), so a
start has nothing to write. It stops at the first stop that fails a check (plan section
8: any exit other than 0 is a STOP); nothing is re-run.

Fresh-lake variant (`--fresh`). docker-compose.scratch.yml points every path of the job to
/data/scratch/p4-stop/, which must not exist yet. Stops at 5, 20 and 40 s, then one start
stopped right after both "query started" lines; that start reads the topic from its
earliest retained offset into the scratch lake. After each stop: exit 0, no OOM kill, no
refusal (so each start accepted what the stop before it left), and the live lake and
checkpoints exactly as before. The scratch folder is kept: deleting it needs the owner's OK.

REPORTED for each stop: when it was sent, the step in progress when the job saw it, each
start-up step's time (the job's "start-up step done" lines), how long the stop took.
Kafka is only read (offsets). The job is left stopped, as it was found. If the first checks
refuse to begin (exit 2), nothing was started, and the job is left as it is, also if it runs.

Exit codes: 0 pass, 2 setup (Kafka down, the job running, COMPOSE_FILE set, the lake not
idle, the scratch folder exists, a start failed), 5 a stop failed a check.

Usage:
    python -m e2e.smoke_stop
    python -m e2e.smoke_stop --fresh
    python -m e2e.smoke_stop --at 2,5          # other moments, in seconds after the start
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from common import delta_log
from e2e import faults_check as fc
from e2e import restart
from e2e.docker_ops import CommandError, Result, container_logs, container_state, run
from e2e.maintenance_run import TABLES, consumed_bronze_version
from e2e.orchestrator import EXIT_SETUP, KAFKA_CONTAINER, SPARK_CONTAINER, Abort, say
from e2e.replay_run import Paths as StatePaths
from e2e.replay_run import read_state
from streaming.start_guard import committed_source_offset, read_checkpoint_state

EXIT_STOP = 5
LIVE_MOMENTS = (2.0, 5.0, 10.0, 15.0, 20.0, 30.0, 40.0, 50.0)
FRESH_MOMENTS = (5.0, 20.0, 40.0)
SCRATCH_FILE = "docker-compose.scratch.yml"
SCRATCH_IN_CONTAINER = "/data/scratch/p4-stop/"
LIVE_DATA = Path("data")
SCRATCH_DATA = Path("data/scratch/p4-stop")
PATH_ENV = ("BRONZE_PATH", "BRONZE_CHECKPOINT_PATH", "STATUS_PATH", "SILVER_PATH",
            "SILVER_CONTROL_PATH", "SILVER_LATE_PATH", "SILVER_CHECKPOINT_PATH",
            "SILVER_STATUS_PATH")


# --- what a stop must leave as it was (pure reads of local files) --------------------

@dataclass(frozen=True)
class Snapshot:
    silver: dict[str, Any]              # query_id, P, C, T, txn_known
    bronze: dict[str, Any]              # query_id, planned, committed
    versions: dict[str, int | None]     # the 10 tables (None: no table)


def snapshot(data: Path) -> Snapshot:
    """The checkpoints and table versions under `data` (data/ or the scratch folder)."""
    lake, cps = data / "lake", data / "checkpoints"
    st = read_state(StatePaths(cps / "silver", lake / TABLES["control"]))
    b = read_checkpoint_state(cps / "bronze")
    return Snapshot(
        silver={"query_id": st.query_id, "P": st.planned, "C": st.committed, "T": st.txn,
                "txn_known": st.txn_known},
        bronze={"query_id": b.query_id, "planned": b.last_planned,
                "committed": b.last_committed},
        versions={t: delta_log.current_version(lake / rel) for t, rel in TABLES.items()})


def changes(before: Snapshot, after: Snapshot) -> list[str]:
    """Everything that differs (empty: nothing changed)."""
    out = []
    if before.silver != after.silver:
        out.append(f"silver checkpoint/control changed: {before.silver} -> {after.silver}")
    if before.bronze != after.bronze:
        out.append(f"bronze checkpoint changed: {before.bronze} -> {after.bronze}")
    for t, v in before.versions.items():
        if after.versions.get(t) != v:
            out.append(f"{t}: v{v} -> v{after.versions.get(t)} (a new commit)")
    return out


def bronze_end_offsets(checkpoint: Path, topic: str) -> dict[int, int] | None:
    """Bronze's committed end offsets per partition (the next offset to read)."""
    committed = committed_source_offset(checkpoint)
    if committed is None or committed[1] is None or topic not in committed[1]:
        return None
    return {int(p): int(o) for p, o in committed[1][topic].items()}


def idle_problems(snap: Snapshot, kafka_end: Mapping[int, int],
                  bronze_end: Mapping[int, int] | None, consumed: int | None,
                  consumed_why: str | None) -> list[str]:
    """Why a start could have something to write (empty: the lake is idle)."""
    out = []
    s, b = snap.silver, snap.bronze
    if not (s["txn_known"] and s["C"] is not None and s["P"] == s["C"] == s["T"]):
        out.append(f"silver checkpoint not quiescent: P {s['P']}, C {s['C']}, T {s['T']}")
    if b["committed"] is None or b["planned"] != b["committed"]:
        out.append(f"bronze checkpoint: planned {b['planned']}, committed {b['committed']}")
    if bronze_end is None:
        out.append("bronze checkpoint: no committed Kafka offsets")
    else:
        out += [f"bronze behind Kafka: {p}" for p in restart.baseline_pending(kafka_end,
                                                                             bronze_end)]
    newest = snap.versions.get("bronze")
    if consumed is None or consumed != newest:
        out.append(f"silver behind bronze: consumed "
                   f"{consumed if consumed is not None else consumed_why}, bronze at v{newest}")
    return out


# --- the job's log (pure) ------------------------------------------------------------

def records(lines: Sequence[str], msg: str) -> list[dict[str, Any]]:
    """JSON log records whose msg is exactly `msg`."""
    return [r for r in fc.log_records(lines, msg) if r.get("msg") == msg]


def startup_timeline(lines: Sequence[str]) -> dict[str, Any]:
    """Where a start got to and where its stop landed, from the job's own log lines."""
    return {
        "steps": [{k: r.get(k) for k in ("step", "step_s", "since_start_s", "ts")}
                  for r in records(lines, "start-up step done")],
        "stop_requested": [{k: r.get(k) for k in ("signal", "during", "ts")}
                           for r in records(lines, "stop requested")],
        "stopped_during_startup": [
            {k: r.get(k) for k in ("after_step", "arrived_during", "wait_s",
                                   "queries_started", "ts")}
            for r in records(lines, "stop requested during start-up")],
        "jvm_gone": [{k: r.get(k) for k in ("step", "error_type", "error")}
                     for r in fc.log_records(lines, "stop requested during start-up, and")],
        "queries_started": sorted({str(r.get("name")) for r in records(lines, "query started")
                                   if r.get("name")}),
        "tables_ready": bool(records(lines, "tables ready")),
        "refused": [x[:500] for x in lines
                    if "start-up refused" in x or "failed to start" in x][:2],
    }


def landed(tl: Mapping[str, Any]) -> str:
    """The step in progress when the job saw the signal ('running': after start-up)."""
    req = tl["stop_requested"]
    return str(req[0]["during"]) if req else "not seen"


def stop_problems(rec: Mapping[str, Any]) -> list[str]:
    """A stop's failed checks (empty: it passed). REPORTED items are not checked here."""
    out = []
    if rec["exit_code"] != 0:
        out.append(f"exit code {rec['exit_code']} (expected 0)")
    if rec["oom_killed"]:
        out.append("the job was OOM killed")
    tl = rec["timeline"]
    if not tl["stop_requested"]:
        out.append("the job never logged 'stop requested': its handler did not see the signal")
    if tl["refused"]:
        out.append(f"a start-up refusal or failure: {tl['refused'][0][:300]}")
    for s in tl["stopped_during_startup"]:
        done = [x["step"] for x in tl["steps"]]
        if not done or s["after_step"] != done[-1]:
            out.append(f"stopped after {s['after_step']!r}, but the last step done is "
                       f"{done[-1] if done else None!r}")
    out += list(rec["changes"])
    return out


DOCKER_TIME = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)",
                         re.ASCII)


def docker_time(value: str | None) -> float | None:
    """Epoch seconds of a docker State time (up to 9 fraction digits, then 'Z'); None for no
    value and for the zero time docker gives a container that has not finished.

    Raises:
        ValueError: The text does not read as a time, or has no zone. Never a guess: Python
            takes a time without a zone as local time (D10.3).
    """
    if value is None:
        return None
    # The pattern first: fromisoformat() alone skips anything after the sixth digit.
    m = DOCKER_TIME.fullmatch(value)
    if m is None:
        raise ValueError(f"not a docker time with a zone: {value!r}")
    when = datetime.fromisoformat(f"{m[1]}.{(m[2] or '0')[:6]:0<6}{m[3]}")
    return None if when.year == 1 else when.timestamp()


def log_time(ts: str | None) -> float | None:
    return datetime.fromisoformat(ts).timestamp() if ts else None


def parse_moments(text: str) -> tuple[float, ...]:
    out = tuple(float(x) for x in text.split(",") if x.strip())
    if not out or any(x <= 0 for x in out):
        raise argparse.ArgumentTypeError("--at: positive seconds, comma separated")
    return out


# --- docker ----------------------------------------------------------------------------

def compose(fresh: bool) -> list[str]:
    files = ["-f", "docker-compose.yml"] + (["-f", SCRATCH_FILE] if fresh else [])
    return ["docker", "compose", *files, "--profile", "spark"]


def up(fresh: bool) -> Result:
    return run([*compose(fresh), "up", "-d", "spark"], timeout=300)


def stop(fresh: bool) -> Result:
    return run([*compose(fresh), "stop", "spark"], timeout=180)


def inspect(fmt: str) -> Any:
    res = run(["docker", "inspect", "--format", fmt, SPARK_CONTAINER], timeout=20)
    if res.returncode != 0:
        raise CommandError(f"docker inspect {SPARK_CONTAINER} failed: {res.stderr.strip()}")
    return json.loads(res.stdout)


def env_problem(env: Sequence[str], fresh: bool) -> str | None:
    """The started container must have the scratch paths (--fresh) or none of them."""
    vals = dict(e.split("=", 1) for e in env if "=" in e)
    if fresh:
        bad = [k for k in PATH_ENV if not vals.get(k, "").startswith(SCRATCH_IN_CONTAINER)]
        return f"not on the scratch lake: {bad}" if bad else None
    bad = [k for k, v in vals.items() if "/data/scratch" in v]
    return f"scratch paths in the default job: {bad}" if bad else None


def preflight(fresh: bool, topic: str) -> dict[str, Any]:
    """Refuse (Abort, exit 2) unless the sweep can run; returns what it read."""
    env_file = Path(".env")
    if os.environ.get("COMPOSE_FILE") or (
            env_file.exists() and "COMPOSE_FILE" in env_file.read_text(encoding="utf-8")):
        raise Abort(EXIT_SETUP, "COMPOSE_FILE is set (shell or .env): refusing, it could load "
                                "the scratch file into normal runs")
    if not container_state(KAFKA_CONTAINER).running:
        raise Abort(EXIT_SETUP, "Kafka is not running; run `make up`")
    if container_state(SPARK_CONTAINER).running:
        raise Abort(EXIT_SETUP, "the job is running; stop it first (make spark-stop)")
    out: dict[str, Any] = {}
    kafka_end = kafka_offsets(topic, "-1")
    out["kafka_end"] = kafka_end
    if fresh:
        if SCRATCH_DATA.exists():
            raise Abort(EXIT_SETUP, f"{SCRATCH_DATA} exists: --fresh needs it gone (deleting "
                                    "it needs the owner's OK)")
        earliest = kafka_offsets(topic, "-2")
        out["kafka_earliest"] = earliest
        out["kafka_messages_retained"] = sum(kafka_end[p] - earliest.get(p, 0)
                                             for p in kafka_end)
        return out
    snap = snapshot(LIVE_DATA)
    consumed, why = consumed_bronze_version(LIVE_DATA / "checkpoints" / "silver")
    problems = idle_problems(snap, kafka_end,
                             bronze_end_offsets(LIVE_DATA / "checkpoints" / "bronze", topic),
                             consumed, why)
    out["silver_consumed_bronze_version"] = consumed
    if problems:
        raise Abort(EXIT_SETUP, "the lake is not idle, so a start could write:\n  "
                    + "\n  ".join(problems)
                    + "\n  start the job until it is idle (make spark-up), then make spark-stop",
                    short="lake not idle: " + "; ".join(problems))
    return out


def kafka_offsets(topic: str, time_arg: str) -> dict[int, int]:
    """Kafka's latest (-1) or earliest (-2) offsets: a read."""
    res = run(["docker", "exec", KAFKA_CONTAINER, "/opt/kafka/bin/kafka-get-offsets.sh",
               "--bootstrap-server", "kafka:29092", "--topic", topic, "--time", time_arg],
              timeout=60)
    if res.returncode != 0:
        raise CommandError(f"kafka-get-offsets failed: {(res.stderr or res.stdout).strip()}")
    return restart.parse_kafka_end_offsets(res.stdout, topic)


def wait_both_started(since: float, timeout: float) -> str | None:
    """Wait for "query started" for bronze and silver; None when both, else why not."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        tl = startup_timeline(container_logs(SPARK_CONTAINER, since=since))
        if {"bronze", "silver"} <= set(tl["queries_started"]):
            return None
        if tl["refused"]:
            return f"start-up refused or failed: {tl['refused'][0][:300]}"
        if not container_state(SPARK_CONTAINER).running:
            return "the job stopped on its own"
        time.sleep(1)
    return f"no 'query started' for both queries within {timeout:.0f} s"


def one_stop(at_s: float | None, fresh: bool, live0: Snapshot,
             start_timeout: float) -> dict[str, Any]:
    """Start the job, stop it `at_s` seconds after its container started (None: right
    after both queries started), and judge the stop."""
    rec: dict[str, Any] = {"moment_s": at_s}
    res = up(fresh)
    if res.returncode != 0:
        raise Abort(EXIT_SETUP, f"could not start the job: {res.stderr.strip()[-300:]}")
    started = docker_time(inspect("{{json .State.StartedAt}}"))
    assert started is not None
    rec["started_at"] = datetime.fromtimestamp(started, UTC).isoformat()
    if why := env_problem(inspect("{{json .Config.Env}}"), fresh):
        stop(fresh)
        raise Abort(EXIT_SETUP, f"wrong job started ({why}); stopped it")
    if at_s is None:
        if why := wait_both_started(started, start_timeout):
            stop(fresh)
            raise Abort(EXIT_STOP, f"the last start did not start both queries: {why}")
    else:
        time.sleep(max(0.0, started + at_s - time.time()))
    sent = time.time()
    t = time.monotonic()
    res = stop(fresh)
    rec["stop_command_s"] = round(time.monotonic() - t, 2)
    state = inspect("{{json .State}}")
    if state.get("Running"):
        raise Abort(EXIT_STOP, f"the job still runs after `compose stop`: {res.stderr.strip()}")
    finished = docker_time(state.get("FinishedAt"))
    lines = container_logs(SPARK_CONTAINER, since=started)
    tl = startup_timeline(lines)
    seen = log_time(tl["stop_requested"][0]["ts"]) if tl["stop_requested"] else None
    rec.update(
        exit_code=state.get("ExitCode"), oom_killed=bool(state.get("OOMKilled")),
        sent_after_s=round(sent - started, 2),
        seen_after_s=round(seen - started, 2) if seen is not None else None,
        landed=landed(tl),
        stop_took_s=round(finished - sent, 2) if finished is not None else None,
        timeline=tl, changes=changes(live0, snapshot(LIVE_DATA)), log=lines)
    if fresh:
        rec["scratch"] = asdict(snapshot(SCRATCH_DATA))
    rec["problems"] = stop_problems(rec)
    return rec


def scratch_rows() -> dict[str, Any]:
    """Rows in the scratch bronze and silver tables, from their logs (REPORTED)."""
    out: dict[str, Any] = {}
    for t in ("bronze", "silver", "late"):
        path = SCRATCH_DATA / "lake" / TABLES[t]
        v = delta_log.current_version(path)
        try:
            out[t] = None if v is None else delta_log.appended_between(path, -1, v).rows
        except delta_log.DeltaLogError as exc:
            out[t] = f"error: {exc}"
    return out


def describe(i: int, n: int, rec: Mapping[str, Any]) -> str:
    steps = ", ".join(f"{s['step']} {s['step_s']}s" for s in rec["timeline"]["steps"])
    at = "after 'query started'" if rec["moment_s"] is None else f"at {rec['moment_s']:g}s"
    return (f"      stop {i}/{n} {at}: sent +{rec['sent_after_s']}s, seen +"
            f"{rec['seen_after_s']}s during {rec['landed']!r}; exit {rec['exit_code']}, "
            f"stop took {rec['stop_took_s']}s; steps: {steps or 'none'}")


def sweep(args: argparse.Namespace, ev: dict[str, Any]) -> None:
    fresh = args.fresh
    moments: list[float | None] = list(args.at or (FRESH_MOMENTS if fresh else LIVE_MOMENTS))
    if fresh:
        moments.append(None)
    say(f"[1/3] preconditions ({'fresh scratch lake' if fresh else 'live lake, idle'})")
    ev["pre"] = preflight(fresh, args.topic)
    live0 = snapshot(LIVE_DATA)
    ev["live_before"] = asdict(live0)
    say(f"      live silver P/C/T {live0.silver['P']}/{live0.silver['C']}/{live0.silver['T']};"
        f" bronze v{live0.versions['bronze']}, silver v{live0.versions['silver']}"
        + (f"; Kafka holds {ev['pre']['kafka_messages_retained']} messages" if fresh else ""))
    say(f"[2/3] {len(moments)} starts, each stopped gracefully")
    for i, at in enumerate(moments, 1):
        rec = one_stop(at, fresh, live0, args.start_timeout)
        ev["stops"].append(rec)
        say(describe(i, len(moments), rec))
        if rec["problems"]:
            raise Abort(EXIT_STOP, f"stop {i} failed:\n  " + "\n  ".join(rec["problems"]),
                        short=f"stop {i}: " + "; ".join(rec["problems"]))
    say("[3/3] end state")
    if container_state(SPARK_CONTAINER).running:
        raise Abort(EXIT_STOP, "the job is running after the last stop")
    if moved := changes(live0, snapshot(LIVE_DATA)):
        raise Abort(EXIT_STOP, "the live lake changed:\n  " + "\n  ".join(moved))
    if fresh:
        ev["scratch_rows"] = scratch_rows()
        say(f"      scratch lake kept at {SCRATCH_DATA}: rows {ev['scratch_rows']}; versions "
            f"{ev['stops'][-1]['scratch']['versions']}")
        say("      the next `make spark-up` recreates the job from docker-compose.yml")
    say("      live lake unchanged; job stopped")


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--fresh", action="store_true",
                   help=f"stop starts on a fresh scratch lake ({SCRATCH_DATA})")
    p.add_argument("--at", type=parse_moments, default=None,
                   help="moments in seconds after the start, e.g. 2,5,10")
    p.add_argument("--topic", default=os.environ.get("TOPIC_NAME", "game-events"))
    p.add_argument("--start-timeout", type=float, default=240.0,
                   help="--fresh's last start: seconds to wait for both 'query started'")
    p.add_argument("--evidence-dir", type=Path, default=Path("data/e2e"))
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    t0 = time.monotonic()
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    ev: dict[str, Any] = {"scenario": "smoke-stop", "fresh": args.fresh, "stops": [],
                          "started": stamp}
    summary: dict[str, Any] = {"scenario": "smoke-stop", "fresh": args.fresh}
    code = 0
    try:
        sweep(args, ev)
    except Abort as exc:
        code = exc.code
        say(f"\nFAIL (exit {code}): {exc}")
        summary["error"] = exc.short
    except (CommandError, OSError, ValueError) as exc:
        code = EXIT_SETUP
        say(f"\nFAIL (exit {code}): {exc}")
        summary["error"] = str(exc)
    except KeyboardInterrupt:
        code = 130
        summary["error"] = "interrupted"
    finally:
        # Only after preflight passed was the job stopped when we began, so only then is a
        # running job ours to stop (D10.3).
        if "pre" in ev:
            try:
                if container_state(SPARK_CONTAINER).running:
                    say("      the job is running; stopping it (it was stopped when we began)")
                    stop(args.fresh)
            except CommandError as exc:
                say(f"      could not check the job ({exc}); check it with: docker ps")
        else:
            say("      nothing was started or stopped: the job is as it was")
        args.evidence_dir.mkdir(parents=True, exist_ok=True)
        path = args.evidence_dir / f"smoke_stop_{stamp}{'_fresh' if args.fresh else ''}.json"
        ev.update(exit_code=code, error=summary.get("error"))
        path.write_text(json.dumps(ev, indent=2, default=str) + "\n", encoding="utf-8")
        summary.update(
            result="PASS" if code == 0 else "FAIL", exit_code=code, evidence=str(path),
            stops=[{"at": r["moment_s"], "exit": r["exit_code"], "landed": r["landed"],
                    "seen_s": r["seen_after_s"], "stop_s": r["stop_took_s"]}
                   for r in ev["stops"]],
            total_s=round(time.monotonic() - t0, 1))
        say(f"SUMMARY {json.dumps(summary, separators=(',', ':'))}")
    return code


if __name__ == "__main__":
    sys.exit(main())
