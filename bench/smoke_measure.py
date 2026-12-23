"""Measure one smoke target: silver/bronze addBatch per batch + memory (Phase 3 slice 1).

Wraps ONE make target (the target itself does the Kafka writes; this script does none):

    1. starts e2e.memory_sampler (docker stats + Spark REST /executors), stopped by a file,
       and bench.cgroup_sampler (every valkyrie-* container's cgroup files, the laptop
       sum; slice 3, D3.8) with the same stop file; and e2e.nmt (Phase 4 slice 6, D4.6):
       every Spark container's threads and, for a JVM started with NMT=1, its native memory
       (`nmt`; left out with --no-sampler, where the target samples the job itself);
    2. runs `make <target>` and keeps its full output;
    3. reads `docker logs valkyrie-spark` for the run's window and keeps every
       "batch progress" line with input rows (silver and bronze);
    4. prints one JSON document and appends it to --out.

Phase 4 (owner, 2026-12-20): verify's whole JSON report of each verify the target runs is
kept with the evidence, in `<--out's folder>/verify/` (E2E_VERIFY_REPORT_DIR, see
e2e.orchestrator.save_verify_report); the document lists the files (`verify_reports`).

Slice 6 (D3.11, report-only): also the job's per-batch step timers from its "silver batch"
records in the window (`wm_read_ms`, `d_open_read_ms`, `merge_ms`, `cut_ms`, `dlq_ms`;
lists plus medians over the same steady batches as addBatch), and `files_read`: the files
the newest MERGE's scan read (Spark UI metrics), copied from the SUMMARY line's
silver_evidence.merge_scan (null when the target does not measure it).

Method, fixed before the Phase 3 baseline (docs/plans/phase3-slice1-report.md):
    median silver addBatch over the batches with rows, excluding the first silver batch
    after a Spark start (reported separately as `first_after_start_ms`); spread = max - min
    of the per-run medians; memory = container peak over the run, heap peak since JVM start.

Usage (repo root, Spark stopped before the first run of a sequence):
    .venv/bin/python -m bench.smoke_measure smoke --label base-1 --out docs/plans/s1/base.jsonl
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from e2e import nmt
from e2e.orchestrator import VERIFY_REPORT_DIR_ENV

CONTAINER = "valkyrie-spark"


def spark_started_at() -> str | None:
    """Container start time (RFC 3339) or None if there is no container."""
    r = subprocess.run(["docker", "inspect", "-f", "{{.State.StartedAt}}", CONTAINER],
                       capture_output=True, text=True, check=False)
    return r.stdout.strip() if r.returncode == 0 else None


STEP_FIELDS = ("wm_read_ms", "d_open_read_ms", "merge_ms", "cut_ms", "dlq_ms")


def job_log(since: str, until: str) -> list[str]:
    r = subprocess.run(["docker", "logs", "--since", since, "--until", until, CONTAINER],
                       capture_output=True, text=True, check=False)
    return (r.stdout + r.stderr).splitlines()


def step_timers(lines: list[str], skip_first: bool) -> dict[str, Any]:
    """The job's step timers of the window's silver batches with rows: {field: {"ms":
    [...], "median": m}}; the first batch is left out when this run started Spark (as
    for addBatch)."""
    from e2e.silver_checks import silver_batch_records

    recs = [r for r in silver_batch_records(lines) if (r.get("rows_in") or 0) > 0]
    if skip_first:
        recs = recs[1:]
    out: dict[str, Any] = {"batches": len(recs)}
    for f in STEP_FIELDS:
        ms = [int(r[f]) for r in recs if r.get(f) is not None]
        out[f] = {"ms": ms, "median": statistics.median(ms) if ms else None}
    return out


def files_read(summary_line: str | None) -> int | None:
    """silver_evidence.merge_scan.files_read of the SUMMARY line, or None."""
    if not summary_line:
        return None
    try:
        doc = json.loads(summary_line.split(" ", 1)[1])
    except (IndexError, ValueError):
        return None
    scan = ((doc.get("silver_evidence") or {}).get("merge_scan") or {})
    return scan.get("files_read") if scan.get("measured") else None


def progress_lines(since: str, until: str, lines: list[str] | None = None
                   ) -> list[dict[str, Any]]:
    out = []
    for line in (job_log(since, until) if lines is None else lines):
        if '"batch progress"' not in line:
            continue
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        if rec.get("num_input_rows", 0) > 0:
            out.append({k: rec.get(k) for k in ("ts", "query", "batch_id", "num_input_rows",
                                                 "add_batch_ms", "trigger_ms")})
    return out


def new_files(folder: Path, before: set[str]) -> list[str]:
    """The files in `folder` that were not in `before`, sorted (paths as str)."""
    now = {str(f) for f in folder.glob("*.json")} if folder.is_dir() else set()
    return sorted(now - before)


def save_output(path: Path | None, text: str) -> None:
    """Phase 4 slice 5b: keep the target's whole output (stdout, then stderr), e.g. verify's
    JSON report, which the record's 25-line tail cuts."""
    if path is not None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("target", help="make target, e.g. smoke, smoke-late, smoke-dupes")
    p.add_argument("--label", required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--peak-limit-gib", type=float, default=2.8)
    p.add_argument("--no-sampler", action="store_true",
                   help="the target samples memory itself (smoke-late)")
    p.add_argument("--save-output", type=Path,
                   help="also write the target's whole output to this file")
    p.add_argument("--nmt-interval", type=float, default=30.0,
                   help="seconds between two readings of e2e.nmt")
    a = p.parse_args(argv)
    a.out.parent.mkdir(parents=True, exist_ok=True)
    started_before = spark_started_at()
    t0 = datetime.now(UTC)
    stop = Path(tempfile.mkdtemp()) / "stop"
    sampler = None if a.no_sampler else subprocess.Popen(
        [sys.executable, "-m", "e2e.memory_sampler", "--until-file", str(stop),
         "--seconds", "3600", "--label", a.label,
         "--container-peak-gib", str(a.peak_limit_gib)],
        stdout=subprocess.PIPE, text=True)
    cgroups = subprocess.Popen(
        [sys.executable, "-m", "bench.cgroup_sampler", "--until-file", str(stop)],
        stdout=subprocess.PIPE, text=True)
    native = None if a.no_sampler else nmt.Child(stop, [nmt.EVERY_SPARK], a.nmt_interval)
    reports = a.out.parent / "verify"
    before = set(new_files(reports, set()))
    m0 = time.monotonic()
    run = subprocess.run(["make", a.target], capture_output=True, text=True, check=False,
                         env={**os.environ, VERIFY_REPORT_DIR_ENV: str(reports)})
    seconds = round(time.monotonic() - m0, 1)
    memory: dict[str, Any] | None = None
    stop.touch()
    if sampler is not None:
        out, _ = sampler.communicate(timeout=120)
        line = next((x for x in out.splitlines() if x.startswith("MEMORY ")), None)
        memory = json.loads(line[len("MEMORY "):]) if line else None
    native_memory = None if native is None else native.result()
    c_out, _ = cgroups.communicate(timeout=120)
    c_line = next((x for x in c_out.splitlines() if x.startswith("CGROUPS ")), None)
    containers = json.loads(c_line[len("CGROUPS "):]) if c_line else None
    t1 = datetime.now(UTC)
    started_after = spark_started_at()
    log_lines = job_log(t0.isoformat(), t1.isoformat())
    batches = progress_lines(t0.isoformat(), t1.isoformat(), log_lines)
    silver = [b for b in batches if b["query"] == "silver"]
    first_after_start = None
    if started_before != started_after and silver:       # this run started Spark
        first_after_start = silver[0]["add_batch_ms"]
        steady = silver[1:]
    else:
        steady = silver
    ms = [b["add_batch_ms"] for b in steady if b["add_batch_ms"] is not None]
    text = run.stdout + run.stderr
    save_output(a.save_output, text)
    summary = next((x for x in reversed(text.splitlines()) if x.startswith("SUMMARY")), None)
    doc = {
        "label": a.label, "target": a.target, "exit_code": run.returncode, "seconds": seconds,
        "window": [t0.isoformat(), t1.isoformat()],
        "spark_started_by_this_run": started_before != started_after,
        "silver_batches": len(silver), "first_after_start_ms": first_after_start,
        "silver_add_batch_ms": ms,
        "silver_median_ms": statistics.median(ms) if ms else None,
        "silver_max_ms": max(ms) if ms else None,
        "silver_over_10s": sum(1 for x in ms if x > 10_000),
        "bronze_add_batch_ms": [b["add_batch_ms"] for b in batches if b["query"] == "bronze"],
        "steps": step_timers(log_lines, started_before != started_after and bool(silver)),
        "files_read": files_read(summary),
        "memory": memory, "containers": containers, "nmt": native_memory,
        "summary_line": summary,
        "verify_reports": new_files(reports, before),
        "output_tail": text.splitlines()[-25:],
    }
    with a.out.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(doc) + "\n")
    print(json.dumps({k: v for k, v in doc.items() if k not in ("output_tail", "nmt")},
                     indent=1))
    return run.returncode


if __name__ == "__main__":
    raise SystemExit(main())
