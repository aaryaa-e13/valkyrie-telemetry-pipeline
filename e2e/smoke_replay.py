"""smoke-replay: a REAL bad-data run, then a replay of its SEA match under rules v2 (D3.8).

Slice 3 plan 5.1. Steps:
    1. as smoke-bad: seed search (no Kafka), start the job, send simulator/config.bad.yaml
       (backfill); one match gets region SEA (bad_enum under v1, the stream's version)
    2. before-replay verify (spark-tools): the full smoke-bad judgement (e2e.smoke_bad)
    3. stop the job gracefully; e2e.replay_run settles if P == C + 1, takes the lease, and
       while it holds the lease runs the LEASE PROBE: start the job, expect exit 2
       "writer lease held by rp-<run_id>" and no query start (0 Kafka writes)
    4. the replay: REPLAY_ID=rp-<run_id> RULES_VERSION=2 REASONS=bad_enum (spark-batch)
    5. after-replay verify (spark-tools; the job is stopped), with R12
    6. the same replay id again: exit 0 "already completed", 0 version changes in silver,
       late, DLQ, resolutions, replays and control; verify R12 again
    7. the job is left stopped (the next run starts it; R12i judges its first cut)

Exit codes: 0 PASS; 1 FAIL (a rule failed, a probe or replay check failed); 2 setup,
refused or "not checkable" (never PASS); 3, 4 as e2e.orchestrator; 6 evidence incomplete
(0 SEA rows selected, 0 passed).

Memory is measured from outside: bench/smoke_measure.py wraps `make smoke-replay`;
`memory_lines` below applies D3.8 to its JSON document.

    python -m e2e.smoke_replay
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Callable, Mapping
from dataclasses import asdict
from pathlib import Path
from typing import Any

from common import delta_log
from common.manifest_reader import BadData
from e2e import replay_run as rr
from e2e import smoke_bad as sb
from e2e.docker_ops import (
    CommandError,
    compose_stop_spark,
    compose_up_spark,
    container_logs,
    container_state,
)
from e2e.memory_sampler import jvm_metrics
from e2e.orchestrator import (
    EXIT_PASS,
    EXIT_SETUP,
    EXIT_VERIFY,
    MODES,
    Abort,
    Run,
    add_common_args,
    ensure_services,
    rule_verdicts,
    say,
    send_and_wait,
    summarize_verify,
    verify_report,
)

EXIT_INCOMPLETE = 6
RULES_VERSION = 2
REASONS = ("bad_enum",)
AFTER_RULES = (*sb.RULES, "R12")
R6_RULES = ("R6a", "R6b", "R6c", "R6d")
TABLES = {
    "silver": Path("data/lake/silver/game_events"),
    "late": Path("data/lake/silver/late_events"),
    "dlq": Path("data/lake/silver/dead_letter"),
    "resolutions": Path("data/lake/_control/dlq_resolutions"),
    "replays": Path("data/lake/_control/replays"),
    "control": Path("data/lake/_control/silver_batches"),
}
PROBE_TIMEOUT_S = 180.0
JOB_UI = "http://localhost:4040"
GIB = 1024 ** 3


def table_versions(tables: Mapping[str, Path] = TABLES) -> dict[str, int | None]:
    return {k: delta_log.current_version(p) for k, p in tables.items()}


# --- judges (pure) -------------------------------------------------------------------------

def judge_probe(probe: Mapping[str, Any], replay_id: str) -> list[str]:
    """Plan 5.3 item 2: exit 2, the lease message, no query start, checkpoint unchanged."""
    out = []
    if probe.get("exit_code") != 2:
        out.append(f"lease probe: the job exited {probe.get('exit_code')}, expected 2")
    if not probe.get("message_ok"):
        out.append(f"lease probe: no 'writer lease held by {replay_id}' line: "
                   f"{probe.get('refused_lines')}")
    if probe.get("query_started"):
        out.append("lease probe: the job started (a 'starting' or 'tables ready' line)")
    if not probe.get("state_unchanged"):
        out.append(f"lease probe: checkpoint changed {probe.get('before')} -> "
                   f"{probe.get('after')}")
    return out


def judge_replay(rep: Mapping[str, Any], replay_id: str, *, again: bool) -> list[str]:
    """Plan 5.3 items 3 and 6 (the wrapper's report, e2e.replay_run.Report as a dict)."""
    out = []
    want = "replay already completed" if again else "replay completed"
    if rep.get("exit_code") != 0:
        out.append(f"replay {'again ' if again else ''}exit {rep.get('exit_code')}: "
                   f"{rep.get('refused') or (rep.get('replay') or {}).get('error')}")
        return out
    fields = rep.get("replay") or {}
    if fields.get("msg") != want:
        out.append(f"replay log line {fields.get('msg')!r}, expected {want!r}")
    if fields.get("replay_id") not in (None, replay_id):
        out.append(f"replay id {fields.get('replay_id')} != {replay_id}")
    if rep.get("lease") != "released":
        out.append(f"lease {rep.get('lease')!r} after an exit 0")
    states = rep.get("states") or []
    if not states or any(s.get("committed") != states[-1].get("committed")
                         for s in states[-2:]):
        out.append(f"C moved between the wrapper's reads: {states}")
    return out


def judge_after(report: Mapping[str, Any], bad: BadData, replay_id: str,
                replay_fields: Mapping[str, Any] | None) -> tuple[int, list[str],
                                                                  dict[str, Any]]:
    """Plan 5.3 items 4 and 5: (exit code, problems, evidence)."""
    sv = report.get("silver") or {}
    dl = sv.get("dlq") or {}
    v = dl.get("verdicts") or {}
    ov = (sv.get("oracle") or {}).get("verdicts") or {}
    problems: list[str] = []
    if report.get("result") != "PASS":
        problems.append(f"verify {report.get('result')}: {report.get('notes')}")
    problems += [f"{r} {v.get(r)}" for r in AFTER_RULES if v.get(r) == "FAIL"]
    problems += [f"{r} {ov.get(r)}" for r in R6_RULES if ov.get(r) == "FAIL"]
    if problems:
        return EXIT_VERIFY, problems, {}
    nc = [f"{r} {v.get(r)}" for r in AFTER_RULES if v.get(r) != "PASS"]
    nc += [f"{r} {ov.get(r)}" for r in R6_RULES if ov.get(r) != "PASS"]
    if not (sv.get("consistency") or {}).get("checkable"):
        nc.append(f"consistency not checkable: {(sv.get('consistency') or {}).get('reason')}")
    if nc:
        return sb.EXIT_NOT_CHECKABLE, nc, {}
    assert bad.bad_events is not None
    sea = {e for e, b in bad.bad_events.items() if b.kind == "new_region"}
    run_bad = set(bad.bad_events)
    r12 = dl.get("r12") or {}
    mine = set((r12.get("resolved_ids_by_replay") or {}).get(replay_id, []))
    counts = (replay_fields or {}).get("counts") or {}
    ev = {"sea_events": len(sea), "resolved_by_this_replay": len(mine),
          "run_resolved": len(mine & run_bad), "sea_resolved": len(sea & mine),
          "other_run_bad_resolved": sorted(mine & (run_bad - sea))[:20],
          "selected": counts.get("selected"), "passed": counts.get("passed"),
          "to_silver": counts.get("to_silver"), "to_late": counts.get("to_late"),
          "still_rejected": counts.get("still_rejected"),
          "not_replayable_keyless": counts.get("not_replayable_keyless"),
          "cut_source": dl.get("cut_source")}
    if not sea or not counts.get("selected") or not counts.get("passed"):
        return EXIT_INCOMPLETE, [f"evidence incomplete: {len(sea)} SEA events, selected "
                                 f"{counts.get('selected')}, passed {counts.get('passed')}"], ev
    if sea - mine:
        problems.append(f"{len(sea - mine)} SEA events of the run not resolved by "
                        f"{replay_id}: {sorted(sea - mine)[:10]}")
    if mine & (run_bad - sea):
        problems.append(f"{replay_id} resolved other bad events of the run: "
                        f"{ev['other_run_bad_resolved']}")
    if counts.get("passed") != len(mine):
        problems.append(f"the replay's passed {counts.get('passed')} != its resolutions "
                        f"{len(mine)} in verify")
    if dl.get("cut_source") != f"replay {replay_id}":
        problems.append(f"newest cut is {dl.get('cut_source')}, expected replay {replay_id}")
    return (EXIT_VERIFY if problems else EXIT_PASS), problems, ev


def judge_again(before: Mapping[str, int | None], after: Mapping[str, int | None],
                report: Mapping[str, Any]) -> list[str]:
    out = [f"{t}: version {before[t]} -> {after.get(t)}" for t in before
           if before[t] != after.get(t)]
    v = ((report.get("silver") or {}).get("dlq") or {}).get("verdicts") or {}
    if v.get("R12") != "PASS":
        out.append(f"R12 {v.get('R12')} after the second replay")
    return out


def _gc_share(jvm: Mapping[str, Any] | None) -> float | None:
    if not jvm or not jvm.get("measured") or not jvm.get("uptime_ms"):
        return None
    return round((jvm.get("gc_ms") or 0) / jvm["uptime_ms"], 4)


def memory_lines(doc: Mapping[str, Any], heap_bytes: int | None = None,
                 job_jvm: Mapping[str, Any] | None = None
                 ) -> tuple[list[str], dict[str, Any]]:
    """D3.8 on one bench.smoke_measure document: (STOP lines crossed, reported numbers).

    The job: STOP lines (peak <= 2.8 GiB, GC <= 10 %, 0 OOM, 0 swap). spark-tools,
    spark-batch, spark-gold (slice 4) and smoke-faults' valkyrie-fault-* containers
    (slice 5): STOP only on an OOM kill. Everything else
    (their peaks, anon, swap, the spark-batch heap, the laptop sum) is reported.
    `job_jvm`: the job's JVM metrics read before smoke-replay stopped it (the sampler's
    end-of-run read finds no job then)."""
    stops: list[str] = []
    mem = dict(doc.get("memory") or {})
    if mem.get("gc_share") is None and _gc_share(job_jvm) is not None:
        mem["gc_share"] = _gc_share(job_jvm)
        mem["heap_peak_gib"] = round((job_jvm or {}).get("heap_peak_bytes", 0) / GIB, 3)
    cg = doc.get("containers") or {}
    cs = cg.get("containers") or {}
    job = cs.get("valkyrie-spark") or {}
    if mem.get("container_peak_gib") is not None and mem["container_peak_gib"] > 2.8:
        stops.append(f"job container peak {mem['container_peak_gib']} GiB > 2.8")
    if mem.get("gc_share") is not None and mem["gc_share"] > 0.10:
        stops.append(f"job GC {mem['gc_share']:.1%} > 10 %")
    state = mem.get("container_state") or {}
    if state.get("oom_killed") or state.get("exit_code") == 137 or job.get("oom_kills"):
        stops.append("job OOM kill")
    if mem.get("gc_share") is None:
        stops.append("job GC not measured (never PASS)")
    if job.get("swap_peak_max", 0) > 0 or job.get("swap_current_max", 0) > 0:
        stops.append(f"job swap {max(job.get('swap_peak_max', 0), 0)} bytes")
    for name, c in cs.items():
        if name != "valkyrie-spark" and name.startswith(("valkyrie-spark-tools",
                                                         "valkyrie-spark-batch",
                                                         "valkyrie-spark-gold",
                                                         "valkyrie-fault-")) \
                and c.get("oom_kills"):
            stops.append(f"{name}: OOM kill")
    reported = {
        "job_peak_gib": mem.get("container_peak_gib"), "job_heap_peak_gib":
            mem.get("heap_peak_gib"), "job_gc_share": mem.get("gc_share"),
        "containers": {n: {k: c.get(k) for k in ("peak_gib", "anon_gib", "swap_peak_max",
                                                  "oom_kills", "limit_bytes")}
                       for n, c in cs.items()},
        "spark_batch_heap_gib": None if heap_bytes is None else round(heap_bytes / GIB, 3),
        "laptop_sum_max_gib": cg.get("laptop_sum_max_gib"),
        "sum_of_peaks_gib": cg.get("sum_of_peaks_gib"),
    }
    return stops, reported


# --- the run -------------------------------------------------------------------------------

def lease_probe(paths: rr.Paths, replay_id: str,
                sleep: Callable[[float], None] = time.sleep) -> dict[str, Any]:
    """Start the job while the lease is held: it must refuse (exit 2) before its JVM."""
    before = rr.read_state(paths)
    t0 = time.time()
    r = compose_up_spark()
    if r.returncode != 0:
        return {"exit_code": None, "error": r.stderr.strip()[:300]}
    deadline = time.monotonic() + PROBE_TIMEOUT_S
    st = container_state(rr.JOB)
    while st.status == "running" and time.monotonic() < deadline:
        sleep(2.0)
        st = container_state(rr.JOB)
    if st.status == "running":
        compose_stop_spark()
    lines = container_logs(rr.JOB, since=t0)
    refused = [x for x in lines if "start-up refused" in x]
    after = rr.read_state(paths)
    return {"exit_code": st.exit_code, "status": st.status,
            "message_ok": any(f"writer lease held by {replay_id}" in x for x in refused),
            "refused_lines": refused[:2],
            "query_started": any('"starting"' in x or '"tables ready"' in x for x in lines),
            "state_unchanged": before == after, "before": asdict(before),
            "after": asdict(after)}


def run_replay_smoke(run: Run, args: argparse.Namespace) -> int:
    t0 = time.monotonic()
    say(f"[1/7] base seed {run.summary['base_seed']} (fresh); dry-run seed search")
    found = sb.search_seed(run.summary["base_seed"])
    run.summary["seed_search"] = {"seed": found.seed, "tried": found.tried,
                                  "missing": found.missing}
    if found.seed is None:
        raise Abort(EXIT_SETUP, f"no seed in {found.tried} covers every unit; uncovered: "
                                f"{found.missing}")
    run.seed = run.summary["seed"] = found.seed
    ensure_services(start_spark=not args.no_start_spark)
    manifest = send_and_wait(run, args, args.timeout or MODES["bad"]["timeout"], verbose=True)
    bad = manifest.bad_data
    if bad is None or bad.bad_events is None:
        raise Abort(EXIT_SETUP, f"{manifest.path}: no bad_data list")
    rid = f"rp-{manifest.run_id}"
    run.summary.update(replay_id=rid, new_region_match=bad.new_region_match,
                       sea_events=sum(1 for b in bad.bad_events.values()
                                      if b.kind == "new_region"))

    say("[2/7] before-replay verify (spark-tools): the smoke-bad judgement")
    code, report = verify_report(manifest, fail_on_duplicates=True)
    run.summary["verify_before"] = summarize_verify(report)
    jcode, problems, table = sb.judge(report, bad)
    run.summary["evidence_before"] = table
    for line in sb.table_lines(table):
        say(line)
    if code not in (0, 1) and jcode == EXIT_PASS:
        jcode, problems = EXIT_SETUP, [f"verify exited {code}"]
    if jcode != EXIT_PASS:
        raise Abort(jcode, "before the replay: " + "; ".join(problems))

    say("[3/7] stop the job; the wrapper settles, takes the lease, then the lease probe")
    run.summary["job_jvm_before_stop"] = jvm_metrics(JOB_UI)
    r = compose_stop_spark()
    if r.returncode != 0:
        raise Abort(EXIT_SETUP, f"could not stop the job: {r.stderr.strip()[:300]}")
    paths = rr.Paths()
    probe: dict[str, Any] = {}

    def before_replay() -> None:
        probe.update(lease_probe(paths, rid))

    say(f"[4/7] replay {rid}: rules v{RULES_VERSION}, reasons {','.join(REASONS)} "
        "(spark-batch)")
    rep = asdict(rr.run(rid, RULES_VERSION, REASONS, rr.docker_ops(paths), paths,
                        before_replay=before_replay))
    run.summary["probe"] = probe
    run.summary["replay"] = rep
    say(f"      probe: exit {probe.get('exit_code')}, message "
        f"{'yes' if probe.get('message_ok') else 'NO'}; replay exit {rep['exit_code']}")
    problems = judge_probe(probe, rid) if probe else ["lease probe did not run"]
    problems += judge_replay(rep, rid, again=False)
    if rep["exit_code"] == rr.EXIT_REFUSED:
        raise Abort(sb.EXIT_NOT_CHECKABLE, "replay refused: " + "; ".join(problems))
    if problems:
        raise Abort(EXIT_VERIFY, "; ".join(problems))
    fields = rep.get("replay") or {}
    run.summary["replay_heap_bytes"] = fields.get("jvm_heap_peak_bytes")

    say("[5/7] after-replay verify (spark-tools), with R12")
    code, report = verify_report(manifest, fail_on_duplicates=True)
    run.summary["verify_after"] = summarize_verify(report)
    dl = (report.get("silver") or {}).get("dlq") or {}
    run.summary["r12_after"] = {k: v for k, v in (dl.get("r12") or {}).items()
                                if k != "resolved_ids_by_replay"}
    jcode, problems, ev = judge_after(report, bad, rid, fields)
    run.summary["evidence_after"] = ev
    say(f"      {json.dumps(ev)}")
    if jcode != EXIT_PASS:
        raise Abort(jcode, "after the replay: " + "; ".join(problems))

    say(f"[6/7] the same id again ({rid}): already completed, no version changes")
    before = table_versions()
    rep2 = asdict(rr.run(rid, RULES_VERSION, REASONS, rr.docker_ops(paths), paths))
    after = table_versions()
    run.summary["replay_again"] = {"exit_code": rep2["exit_code"],
                                   "msg": (rep2.get("replay") or {}).get("msg"),
                                   "versions_before": before, "versions_after": after}
    problems = judge_replay(rep2, rid, again=True)
    code, report = verify_report(manifest, fail_on_duplicates=True)
    run.summary["rules_again"] = rule_verdicts(report)  # slice 6a S2: PASS or FAIL
    problems += judge_again(before, after, report)
    if problems:
        raise Abort(EXIT_VERIFY, "same id again: " + "; ".join(problems))

    say("[7/7] the job is left stopped")
    run.summary["total_s"] = round(time.monotonic() - t0, 1)
    say(f"PASS: {ev['sea_resolved']} SEA events replayed by {rid} ({ev['to_silver']} to "
        f"silver, {ev['to_late']} to late); {run.summary['total_s']}s total")
    return EXIT_PASS


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="VALKYRIE smoke-replay (replay the SEA match)")
    add_common_args(p)
    args = p.parse_args(argv)
    base = args.seed if args.seed is not None else time.time_ns() // 1_000_000
    run = Run(mode="bad", seed=base, summary={"mode": "smoke-replay", "base_seed": base})
    code = EXIT_PASS
    try:
        code = run_replay_smoke(run, args)
    except Abort as exc:
        code = exc.code
        say(f"\nFAIL (exit {code}): {exc}")
        run.summary["error"] = exc.short
    except CommandError as exc:
        code = EXIT_SETUP
        say(f"\nFAIL (exit {code}): {exc}")
        run.summary["error"] = str(exc)
    except KeyboardInterrupt:
        code = 130
        run.summary["error"] = "interrupted"
    run.summary.update(result={0: "PASS", EXIT_INCOMPLETE: "INCOMPLETE",
                               sb.EXIT_NOT_CHECKABLE: "NOT CHECKABLE"}.get(code, "FAIL"),
                       exit_code=code)
    line = json.dumps(run.summary, separators=(",", ":"), default=str)
    if args.json_summary:
        args.json_summary.parent.mkdir(parents=True, exist_ok=True)
        args.json_summary.write_text(line + "\n", encoding="utf-8")
    say(f"SUMMARY {line}")
    return code


if __name__ == "__main__":
    sys.exit(main())
