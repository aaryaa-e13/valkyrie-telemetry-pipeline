"""smoke-gold: a REAL bad-data run, gold before and after the replay of its SEA match (D3.9).

Slice 4 plan 6.2. Steps:
    1. as smoke-replay: seed search (no Kafka), start the job, send simulator/config.bad.yaml
       (backfill); verify with the full smoke-bad judgement
    2. G1: `make gold` WITH THE JOB RUNNING (spark-gold next to it); verify --layer gold:
       R13 PASS; snapshot both gold tables (pyarrow over the live files)
    3. stop the job; e2e.replay_run settles if needed and takes the writer lease; while it
       holds the lease: the job's lease probe (as smoke-replay) and the GOLD LEASE PROBE
       (`make gold` must exit 1, busy: "writer lease held by rp-<run_id>"; gold/_runs unchanged)
    4. the replay rp-<run_id> (spark-batch)
    5. G2: `make gold` (job stopped); its cut must be the replay's; then one verify with
       --gold: R12, R13 and every smoke-replay "after" rule PASS
    6. the evidence (e2e.gold_evidence, exact): the G1 -> G2 change is exactly the SEA
       match (complete, its sides in the champion stats, everything else identical)
    7. G3: `make gold` again: "up to date", 0 gold version changes
    8. the job is left stopped

Exit codes: 0 PASS; 1 FAIL; 2 setup, refused or not checkable (never PASS); 3, 4 as
e2e.orchestrator; 6 evidence incomplete.

    python -m e2e.smoke_gold
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Mapping
from dataclasses import asdict
from pathlib import Path
from typing import Any

from common import delta_log
from e2e import gold_run as gr
from e2e import replay_run as rr
from e2e import smoke_bad as sb
from e2e import smoke_replay as sr
from e2e.docker_ops import CommandError, compose_stop_spark, run_verify
from e2e.faults_check import live_rows
from e2e.gold_evidence import judge_gold_delta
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
    record_r12_state,
    save_verify_report,
    say,
    send_and_wait,
    summarize_verify,
)

GOLD = {
    "match_results": Path("data/lake/gold/match_results"),
    "champion_patch_stats": Path("data/lake/gold/champion_patch_stats"),
    "runs": Path("data/lake/gold/_runs"),
}
SILVER = Path("data/lake/silver/game_events")
LATE = Path("data/lake/silver/late_events")
MATCH_COLUMNS = ("match_id", "patch_version", "n_patches", "region", "start_time",
                 "end_time", "duration_s", "winning_team", "blue_picks", "red_picks",
                 "n_events", "n_late", "n_replayed", "n_flagged", "flags", "x_checks",
                 "complete")
STAT_COLUMNS = ("champion_id", "patch_version", "games", "wins", "win_rate",
                "games_with_flags")
PICK_COLUMNS = ("match_id", "event_type", "champion_id", "patch_version", "team")


def gold_versions() -> dict[str, int | None]:
    return {k: delta_log.current_version(p) for k, p in GOLD.items()}


def snapshot() -> dict[str, list[dict[str, Any]]]:
    return {"matches": live_rows(GOLD["match_results"], MATCH_COLUMNS),
            "stats": live_rows(GOLD["champion_patch_stats"], STAT_COLUMNS)}


def sea_sides(match_id: str) -> set[tuple[str, str | None, str]]:
    rows = [r for p in (SILVER, LATE) for r in live_rows(p, PICK_COLUMNS)
            if r["match_id"] == match_id and r["event_type"] == "champion_pick"]
    return {(r["champion_id"], r["patch_version"], r["team"]) for r in rows}


# --- judges (pure) -------------------------------------------------------------------------

def judge_gold_run(rep: Mapping[str, Any], *, want: str) -> list[str]:
    """A `make gold` report (e2e.gold_run.Report as a dict): exit 0 with the wanted
    status (completed | up_to_date) and the lease released."""
    out = []
    fields = rep.get("gold") or {}
    if rep.get("exit_code") != 0:
        return [f"gold exit {rep.get('exit_code')}: {rep.get('refused') or fields.get('error')}"]
    if fields.get("status") != want:
        out.append(f"gold status {fields.get('status')!r}, expected {want!r}")
    if rep.get("lease") != "released":
        out.append(f"gold lease {rep.get('lease')!r} after exit 0")
    return out


def judge_gold_probe(rep: Mapping[str, Any], replay_id: str,
                     before: Mapping[str, int | None], after: Mapping[str, int | None],
                     *, lives: bool) -> list[str]:
    """`lives`: the replay is at work, so gold is busy (exit 1); a crashed one refuses (2)."""
    out = []
    code, status = (1, "busy") if lives else (2, "refused")
    if (rep.get("exit_code"), rep.get("status")) != (code, status):
        out.append(f"gold lease probe: exit {rep.get('exit_code')} {rep.get('status')}, "
                   f"expected {code} {status}")
    if f"writer lease held by {replay_id}" not in (rep.get(status) or ""):
        out.append(f"gold lease probe: no 'writer lease held by {replay_id}': "
                   f"{rep.get(status)}")
    if before != after:
        out.append(f"gold lease probe: gold versions changed {before} -> {after}")
    if rep.get("gold_exit") is not None:
        out.append("gold lease probe: the gold job ran")
    return out


def r13_of(report: Mapping[str, Any]) -> tuple[str | None, dict[str, Any]]:
    g = report.get("gold") or {}
    return (g.get("verdicts") or {}).get("R13"), g.get("r13") or {}


def judge_r13(report: Mapping[str, Any], *, want_source: str | None = None,
              want_run: int | None = None) -> list[str]:
    verdict, r = r13_of(report)
    out = []
    if verdict != "PASS":
        out.append(f"R13 {verdict}: {(report.get('gold') or {}).get('notes') or r}")
        return out
    if want_run is not None and r.get("run_id") != want_run:
        out.append(f"R13 judged run {r.get('run_id')}, expected {want_run}")
    if want_source is not None and r.get("cut_source") != want_source:
        out.append(f"gold cut {r.get('cut_source')}, expected {want_source}")
    return out


def judge_up_to_date(rep: Mapping[str, Any], before: Mapping[str, int | None],
                     after: Mapping[str, int | None]) -> list[str]:
    out = judge_gold_run(rep, want="up_to_date")
    if before != after:
        out.append(f"G3: gold versions changed {before} -> {after}")
    return out


# --- the run -------------------------------------------------------------------------------

def _verify(manifest: Any, extra: list[str]) -> tuple[int, dict[str, Any]]:
    res = run_verify(manifest.path.as_posix(), extra, fail_on_duplicates=True)
    try:
        report = json.loads(res.stdout)
    except ValueError:
        tail = "\n".join((res.stdout + res.stderr).splitlines()[-20:])
        raise Abort(EXIT_SETUP if res.returncode == 2 else EXIT_VERIFY,
                    f"verify exited {res.returncode} without a JSON report:\n{tail}") from None
    record_r12_state(report, manifest.path.as_posix())      # as orchestrator.verify_report
    save_verify_report(report, manifest.path)
    return res.returncode, report


def _gold(label: str) -> dict[str, Any]:
    paths = gr.Paths()
    rep = asdict(gr.run(gr.docker_run_gold, paths))
    f = rep.get("gold") or {}
    say(f"      {label}: exit {rep['exit_code']}, {f.get('msg')}, run {f.get('run_id')}, "
        f"cut {f.get('cut_source')}, heap {f.get('jvm_heap_peak_bytes')}, "
        f"{f.get('duration_ms')} ms")
    return rep


def _summary_gold(rep: Mapping[str, Any]) -> dict[str, Any]:
    f = rep.get("gold") or {}
    return {"exit_code": rep.get("exit_code"), "status": f.get("status"),
            "run_id": f.get("run_id"), "cut_source": f.get("cut_source"), "cut": f.get("cut"),
            "counts": f.get("counts"), "duration_ms": f.get("duration_ms"),
            "heap_peak_bytes": f.get("jvm_heap_peak_bytes"), "refused": rep.get("refused")}


def run_gold_smoke(run: Run, args: argparse.Namespace) -> int:
    t0 = time.monotonic()
    say(f"[1/8] base seed {run.summary['base_seed']} (fresh); dry-run seed search")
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
    if bad is None or bad.bad_events is None or not bad.new_region_match:
        raise Abort(EXIT_SETUP, f"{manifest.path}: no bad_data list or no SEA match")
    rid = f"rp-{manifest.run_id}"
    sea = bad.new_region_match
    run.summary.update(replay_id=rid, new_region_match=sea)
    code, report = _verify(manifest, [])
    run.summary["verify_before"] = summarize_verify(report)
    jcode, problems, table = sb.judge(report, bad)
    run.summary["evidence_before"] = table
    for line in sb.table_lines(table):
        say(line)
    if code not in (0, 1) and jcode == EXIT_PASS:
        jcode, problems = EXIT_SETUP, [f"verify exited {code}"]
    if jcode != EXIT_PASS:
        raise Abort(jcode, "before gold: " + "; ".join(problems))

    say("[2/8] G1: make gold with the job running; verify --layer gold (R13)")
    g1 = _gold("G1")
    run.summary["g1"] = _summary_gold(g1)
    problems = judge_gold_run(g1, want="completed")
    if problems:
        raise Abort(EXIT_VERIFY, "G1: " + "; ".join(problems))
    snap1 = snapshot()
    _, rep1 = _verify(manifest, ["--layer", "gold"])
    run.summary["r13_g1"] = {k: v for k, v in r13_of(rep1)[1].items() if k != "counts"}
    problems = judge_r13(rep1, want_run=(g1.get("gold") or {}).get("run_id"))
    if problems:
        raise Abort(EXIT_VERIFY, "G1 R13: " + "; ".join(problems))

    say("[3/8] stop the job; the wrapper settles, takes the writer lease; job + gold probes")
    run.summary["job_jvm_before_stop"] = jvm_metrics(sr.JOB_UI)
    r = compose_stop_spark()
    if r.returncode != 0:
        raise Abort(EXIT_SETUP, f"could not stop the job: {r.stderr.strip()[:300]}")
    paths = rr.Paths()
    probe: dict[str, Any] = {}
    gprobe: dict[str, Any] = {}

    def before_replay() -> None:
        probe.update(sr.lease_probe(paths, rid))
        v0 = gold_versions()
        rep = asdict(gr.run(gr.docker_run_gold, gr.Paths()))
        gprobe.update(report=rep, before=v0, after=gold_versions())

    say(f"[4/8] replay {rid} (spark-batch), with both probes while the lease is held")
    rep = asdict(rr.run(rid, sr.RULES_VERSION, sr.REASONS, rr.docker_ops(paths), paths,
                        before_replay=before_replay))
    run.summary.update(probe=probe, replay=rep,
                       gold_probe={"exit_code": (gprobe.get("report") or {}).get("exit_code"),
                                   "busy": (gprobe.get("report") or {}).get("busy"),
                                   "versions_unchanged": gprobe.get("before")
                                   == gprobe.get("after")})
    problems = sr.judge_probe(probe, rid) if probe else ["job lease probe did not run"]
    problems += (judge_gold_probe(gprobe["report"], rid, gprobe["before"], gprobe["after"],
                                  lives=True)
                 if gprobe else ["gold lease probe did not run"])
    problems += sr.judge_replay(rep, rid, again=False)
    if rep["exit_code"] == rr.EXIT_REFUSED:
        raise Abort(sb.EXIT_NOT_CHECKABLE, "replay refused: " + "; ".join(problems))
    if problems:
        raise Abort(EXIT_VERIFY, "; ".join(problems))
    fields = rep.get("replay") or {}
    run.summary["replay_heap_bytes"] = fields.get("jvm_heap_peak_bytes")

    say("[5/8] G2: make gold (job stopped); one verify with --gold (R12, R13, all rules)")
    g2 = _gold("G2")
    run.summary["g2"] = _summary_gold(g2)
    problems = judge_gold_run(g2, want="completed")
    if (g2.get("gold") or {}).get("cut_source") != f"replay {rid}":
        problems.append(f"G2 cut {(g2.get('gold') or {}).get('cut_source')}, expected "
                        f"replay {rid}")
    if problems:
        raise Abort(EXIT_VERIFY, "G2: " + "; ".join(problems))
    snap2 = snapshot()
    code, report = _verify(manifest, ["--gold"])
    run.summary["verify_after"] = summarize_verify(report)
    dl = (report.get("silver") or {}).get("dlq") or {}
    run.summary["r12_after"] = {k: v for k, v in (dl.get("r12") or {}).items()
                                if k != "resolved_ids_by_replay"}
    run.summary["r13_g2"] = {k: v for k, v in r13_of(report)[1].items() if k != "counts"}
    run.summary["r13_seconds"] = (report.get("gold") or {}).get("r13_seconds")
    jcode, problems, ev = sr.judge_after(report, bad, rid, fields)
    run.summary["evidence_replay"] = ev
    problems += judge_r13(report, want_source=f"replay {rid}",
                          want_run=(g2.get("gold") or {}).get("run_id"))
    if jcode == EXIT_PASS and problems:
        jcode = EXIT_VERIFY
    if jcode != EXIT_PASS:
        raise Abort(jcode, "after the replay: " + "; ".join(problems))

    say("[6/8] evidence: G1 -> G2 is exactly the SEA match")
    sides = sea_sides(sea)
    problems, gev = judge_gold_delta(snap1["matches"], snap2["matches"], snap1["stats"],
                                     snap2["stats"], sea, sides)
    run.summary["evidence_gold"] = gev
    say(f"      {json.dumps(gev, default=str)}")
    if not sides:
        raise Abort(sr.EXIT_INCOMPLETE, f"evidence incomplete: no pick of {sea} in S ∪ L")
    if problems:
        raise Abort(EXIT_VERIFY, "gold evidence: " + "; ".join(problems))

    say("[7/8] G3: make gold again: up to date, no version changes")
    v0 = gold_versions()
    g3 = _gold("G3")
    v1 = gold_versions()
    run.summary["g3"] = {**_summary_gold(g3), "versions_before": v0, "versions_after": v1}
    problems = judge_up_to_date(g3, v0, v1)
    if problems:
        raise Abort(EXIT_VERIFY, "G3: " + "; ".join(problems))

    say("[8/8] the job is left stopped")
    run.summary["total_s"] = round(time.monotonic() - t0, 1)
    say(f"PASS: G1 run {run.summary['g1']['run_id']}, G2 run {run.summary['g2']['run_id']} "
        f"at replay {rid}: +1 complete match ({sea}), {gev.get('stat_rows_changed')} stat "
        f"rows changed; {run.summary['total_s']}s total")
    return EXIT_PASS


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="VALKYRIE smoke-gold (gold around a replay)")
    add_common_args(p)
    args = p.parse_args(argv)
    base = args.seed if args.seed is not None else time.time_ns() // 1_000_000
    run = Run(mode="bad", seed=base, summary={"mode": "smoke-gold", "base_seed": base})
    code = EXIT_PASS
    try:
        code = run_gold_smoke(run, args)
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
    run.summary.update(result={0: "PASS", sr.EXIT_INCOMPLETE: "INCOMPLETE",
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
