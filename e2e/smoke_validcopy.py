"""smoke-validcopy: a valid copy resolves the open DLQ entry, in both orders (D3.1, D4.5).

Phase 4 slice 5b. Two runs of simulator/config.validcopy.yaml (3 short matches, about half
of the events with a bad copy: the same event_id and one keyed hard-rule fault), each sent
in two phases with `--two-phase` (e2e.gated_send) while the job runs:

    V1 bad_first    phase 1: the bad copies. Wait until silver has consumed them: each is
                    in the DLQ (`id:<event_id>`), from a batch <= B1 (the query's newest
                    batch then). Phase 2: every original. Each valid copy goes to silver in
                    a batch > B1 and resolves its entry (`valid_copy`).
    V2 valid_first  phase 1: the originals of the paired events -> silver (batches <= B1).
                    Phase 2: their bad copies and the other originals. Each bad copy is
                    rejected_dup_of_accepted: no DLQ row, no resolution.

The arrangement is checked, not assumed (plan section 9: "bad first in an earlier silver
batch is arranged, not left to timing"). Checks per run, besides verify's rules (R0, R1-R3,
R8, R9, R10a-c, R14, R15 PASS; R4/R5 and R11 are "not checkable" by design with copies):
    arranged   V1: every copy's DLQ row is from a batch <= B1 and its valid row from a
               batch > B1. V2: every paired id's row is from a batch <= B1.
    counted    sum(rejected_dup_of_accepted) over the query's control rows > B1 == the
               valid_first copies delivered (0 for V1). Nothing else sends during the
               smoke, so the batches after B1 hold only the run's second phase.
    resolved   V1: one `valid_copy` resolution per copy, resolved_to = the row's table,
               from the row's (query, batch). V2: no resolution for its ids.
Exit codes: as e2e.orchestrator (0 PASS, 1 checks failed, 2 setup, 3 catch-up).

Usage:
    python -m e2e.smoke_validcopy
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Iterable, Mapping
from typing import Any

from common.delta_log import current_version
from common.manifest_reader import Manifest
from e2e import faults_check as fc
from e2e.docker_ops import CommandError
from e2e.gated_send import GatedSend, GatedSendError
from e2e.orchestrator import (
    EXIT_PASS,
    EXIT_SETUP,
    EXIT_VERIFY,
    MODES,
    Abort,
    add_common_args,
    copies_summary,
    ensure_services,
    rule_verdicts,
    say,
    snapshot,
    verify_report,
    wait_for_catch_up,
    wait_for_silver,
)
from e2e.smoke_faults import PATHS, SILVER_CP, wait_for_bronze_rows
from streaming.start_guard import read_checkpoint_state

CONFIG = "simulator/config.validcopy.yaml"
ORDERS = ("bad_first", "valid_first")
MUST_PASS = ("R0", "silver", "R8", "R9", "R10a", "R10b", "R10c", "R14", "R15")
ACCEPTED_COLS = ("event_id", "silver_query_id", "silver_batch_id", "origin")
DLQ_COLS = ("dlq_key", "key_kind", "silver_query_id", "silver_batch_id")
RES_COLS = ("dlq_key", "event_id", "resolved_by", "resolved_to", "replay_id",
            "resolved_query_id", "resolved_batch_id")
CTL_COLS = ("silver_query_id", "batch_id", "rejected_dup_of_accepted", "dup_of_dlq",
            "late_dup_of_dlq")

Row = Mapping[str, Any]


# --- pure checks (unit-tested) ---------------------------------------------------------------

def accepted_by_id(silver: Iterable[Row], late: Iterable[Row],
                   ids: Iterable[str]) -> dict[str, list[tuple[str, Row]]]:
    """event_id -> its (table, row) in S ∪ L, for these ids."""
    want = set(ids)
    out: dict[str, list[tuple[str, Row]]] = {}
    for table, rows in (("silver", silver), ("late", late)):
        for r in rows:
            if r["event_id"] in want:
                out.setdefault(r["event_id"], []).append((table, r))
    return out


def phase1_problems(order: str, ids: Iterable[str], q: str, b1: int,
                    dlq: Iterable[Row], accepted: Mapping[str, list[tuple[str, Row]]]
                    ) -> list[str]:
    """After phase 1 and silver's catch-up: did the job decide every first message in a
    batch <= B1 (bad_first: a DLQ row; valid_first: a row in S ∪ L)?"""
    p: list[str] = []
    by_key = {r["dlq_key"]: r for r in dlq}
    for eid in sorted(ids):
        if order == "bad_first":
            r = by_key.get(f"id:{eid}")
            if r is None:
                p.append(f"id:{eid}: no DLQ row after phase 1")
                continue
            batch = r["silver_batch_id"]
            if r["silver_query_id"] != q or batch is None or batch > b1:
                p.append(f"id:{eid}: DLQ row from ({r['silver_query_id']}, {batch}), want "
                         f"({q}, <= {b1})")
        else:
            rows = accepted.get(eid, [])
            if len(rows) != 1:
                p.append(f"{eid}: {len(rows)} rows in S ∪ L after phase 1, want 1")
            elif rows[0][1]["silver_batch_id"] > b1:
                p.append(f"{eid}: row from batch {rows[0][1]['silver_batch_id']} > {b1}")
    return p


def run_problems(order: str, copy_ids: Iterable[str], q: str, b1: int,
                 control: Iterable[Row], dlq: Iterable[Row],
                 accepted: Mapping[str, list[tuple[str, Row]]],
                 resolutions: Iterable[Row]) -> tuple[list[str], dict[str, Any]]:
    """The run's own checks after phase 2's catch-up: arranged, counted, resolved."""
    ids = sorted(copy_ids)
    p: list[str] = []
    later = [r for r in control if r["silver_query_id"] == q and r["batch_id"] > b1]
    counted = sum(int(r["rejected_dup_of_accepted"] or 0) for r in later)
    stranded = sum(int(r["dup_of_dlq"] or 0) + int(r["late_dup_of_dlq"] or 0) for r in later)
    want_counted = len(ids) if order == "valid_first" else 0
    if counted != want_counted:
        p.append(f"rejected_dup_of_accepted over batches > {b1}: {counted}, want "
                 f"{want_counted}")
    if stranded:
        p.append(f"dup_of_dlq + late_dup_of_dlq over batches > {b1}: {stranded}, want 0")
    by_key = {r["dlq_key"]: r for r in dlq}
    res: dict[str, list[Row]] = {}
    for r in resolutions:
        res.setdefault(r["dlq_key"], []).append(r)
    tables = {"silver": 0, "late": 0}
    for eid in ids:
        key = f"id:{eid}"
        rows = accepted.get(eid, [])
        if len(rows) != 1:
            p.append(f"{eid}: {len(rows)} rows in S ∪ L, want 1")
            continue
        table, row = rows[0]
        mine = res.get(key, [])
        if order == "valid_first":
            if key in by_key:
                p.append(f"{key}: a DLQ row (valid_first copy), want none")
            if mine:
                p.append(f"{key}: {len(mine)} resolutions, want none")
            if row["silver_batch_id"] > b1:
                p.append(f"{eid}: valid row from batch {row['silver_batch_id']} > {b1}")
            continue
        d = by_key.get(key)
        if d is None or d["silver_batch_id"] is None or d["silver_batch_id"] > b1:
            p.append(f"{key}: DLQ row {None if d is None else d['silver_batch_id']}, want a "
                     f"batch <= {b1}")
        if row["silver_batch_id"] <= b1 or row["silver_query_id"] != q:
            p.append(f"{eid}: valid row from ({row['silver_query_id']}, "
                     f"{row['silver_batch_id']}), want ({q}, > {b1})")
        if len(mine) != 1:
            p.append(f"{key}: {len(mine)} resolutions, want 1")
            continue
        r = mine[0]
        got = (r["resolved_by"], r["replay_id"], r["resolved_to"], r["resolved_query_id"],
               r["resolved_batch_id"])
        want = ("valid_copy", None, table, row["silver_query_id"], row["silver_batch_id"])
        if got != want:
            p.append(f"{key}: resolution {got}, want {want}")
        else:
            tables[table] += 1
    facts = {"b1": b1, "batches_after_b1": sorted(r["batch_id"] for r in later),
             "rejected_dup_of_accepted_after_b1": counted, "resolved": tables}
    return p, facts


def verify_problems(name: str, report: Mapping[str, Any]) -> list[str]:
    """verify's verdicts for one run: MUST_PASS rules PASS, and R15's counts."""
    rules = rule_verdicts(dict(report))
    p = [f"{name}: {r} {rules.get(r)!r}, want PASS" for r in MUST_PASS if rules.get(r) != "PASS"]
    if report.get("result") != "PASS":
        p.append(f"{name}: verify {report.get('result')}: {report.get('notes')}")
    return p


# --- the run ---------------------------------------------------------------------------------

def live(name: str, cols: Iterable[str]) -> list[dict[str, Any]]:
    return fc.live_rows(PATHS[name], cols)


def send_two_phases(name: str, order: str, seed: int, args: argparse.Namespace,
                    out: dict[str, Any]) -> Manifest:
    """Steps 1-7 for one run; returns its manifest once silver has the whole run."""
    timeout = args.timeout if args.timeout is not None else MODES["smoke"]["timeout"]
    baseline, _ = snapshot(args.status_path)
    v0 = current_version(PATHS["bronze"])
    say(f"--- {name}: {order}, seed {seed} ---")
    say("[1] phase 1: the first message of every pair (two-phase simulator run)")
    gs = GatedSend(args.config or CONFIG, seed, ["--bad-copy-order", order],
                   args.manifest_dir)
    try:
        info = gs.wait_phase1()
        say(f"      {info['messages']} messages for {len(info['event_ids'])} ids; waiting "
            "for bronze, then silver")
        wait_for_bronze_rows(v0, int(info["messages"]))
        wait_for_silver(args, False)
        q = read_checkpoint_state(SILVER_CP).query_id or ""
        b1 = max((r["batch_id"] for r in live("control", CTL_COLS)
                  if r["silver_query_id"] == q), default=-1)
        ids = list(info["event_ids"])
        acc = accepted_by_id(live("silver", ACCEPTED_COLS), live("late", ACCEPTED_COLS), ids)
        problems = phase1_problems(order, ids, q, b1, live("dlq", DLQ_COLS), acc)
        out.update(phase1_messages=info["messages"], phase1_ids=len(ids), query_id=q, b1=b1)
        if problems:
            gs.abort()
            raise Abort(EXIT_VERIFY, f"{name}: phase 1 not decided before phase 2:\n  "
                        + "\n  ".join(problems), short="; ".join(problems[:5]))
        say(f"[2] phase 1 decided by batch {b1}; phase 2: the rest")
        gs.release()
        m = gs.finish()
    except GatedSendError as exc:
        raise Abort(EXIT_SETUP, f"{name}: {exc}") from exc
    finally:
        gs.kill()                                   # no-op once the simulator has ended
        out["simulator_tail"] = gs.lines[-6:]
    out.update({"manifest": str(m.path), "events": m.events_delivered, **copies_summary(m)})
    assert m.kafka_offsets is not None
    say(f"      {m.events_delivered} events, {m.messages_delivered} messages; waiting for "
        "bronze, then silver")
    out["catch_up"] = wait_for_catch_up(m, baseline, args, timeout, False)
    out["silver_catch_up"] = wait_for_silver(args, False)
    return m


def judge_run(name: str, order: str, m: Manifest, out: dict[str, Any]) -> list[str]:
    copies = [c.event_id for c in m.bad_copy_entries]
    if not copies or any(c.order != order for c in m.bad_copy_entries):
        return [f"{name}: the manifest lists {len(copies)} copies, not all {order}"]
    acc = accepted_by_id(live("silver", ACCEPTED_COLS), live("late", ACCEPTED_COLS), copies)
    problems, facts = run_problems(order, copies, out["query_id"], out["b1"],
                                   live("control", CTL_COLS), live("dlq", DLQ_COLS), acc,
                                   live("resolutions", RES_COLS))
    out["checks"] = facts
    say(f"[3] verify {name}")
    _, report = verify_report(m, fail_on_duplicates=True)
    problems += verify_problems(name, report)
    dl = (report.get("silver") or {}).get("dlq") or {}
    out["rules"] = rule_verdicts(report)
    out["r15"] = {k: (dl.get("r15") or {}).get(k) for k in (
        "bad_first", "valid_first", "resolved", "violations", "lake_valid_copy_resolutions")}
    return [f"{name}: {x}" for x in problems] if problems else []


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="VALKYRIE smoke-validcopy (D3.1, D4.5)")
    add_common_args(p)
    p.set_defaults(silver_timeout=120.0)      # each phase waits for silver's next batch
    args = p.parse_args(argv)
    base = args.seed if args.seed is not None else time.time_ns() // 1_000_000
    summary: dict[str, Any] = {"mode": "smoke-validcopy", "seed": base}
    code = EXIT_PASS
    t0 = time.monotonic()
    try:
        ensure_services(start_spark=not args.no_start_spark)
        problems: list[str] = []
        for i, order in enumerate(ORDERS):
            name = f"V{i + 1}"
            out: dict[str, Any] = {"order": order, "seed": base + i}
            summary[name] = out
            m = send_two_phases(name, order, base + i, args, out)
            problems += judge_run(name, order, m, out)
        summary["total_s"] = round(time.monotonic() - t0, 1)
        if problems:
            raise Abort(EXIT_VERIFY, "smoke-validcopy failed:\n  " + "\n  ".join(problems),
                        short="; ".join(problems[:5]))
        say(f"PASS: V1 {summary['V1']['checks']['resolved']} resolved; V2 "
            f"{summary['V2']['checks']['rejected_dup_of_accepted_after_b1']} copies "
            f"rejected_dup_of_accepted; {summary['total_s']} s")
    except Abort as exc:
        code = exc.code
        say(f"\nFAIL (exit {code}): {exc}")
        summary["error"] = exc.short
    except CommandError as exc:
        code = EXIT_SETUP
        say(f"\nFAIL (exit {code}): {exc}")
        summary["error"] = str(exc)
    except KeyboardInterrupt:
        code = 130
        summary["error"] = "interrupted"
    except Exception as exc:  # noqa: BLE001 - a bug in this script: report it in the SUMMARY
        import traceback

        code = EXIT_VERIFY
        say(f"\nFAIL (exit {code}): smoke-validcopy crashed:\n{traceback.format_exc()}")
        summary["error"] = f"crash: {exc!r}"
    summary.update(result="PASS" if code == 0 else "FAIL", exit_code=code)
    line = json.dumps(summary, separators=(",", ":"), default=str)
    if args.json_summary:
        args.json_summary.parent.mkdir(parents=True, exist_ok=True)
        args.json_summary.write_text(line + "\n", encoding="utf-8")
    say(f"SUMMARY {line}")
    return code


if __name__ == "__main__":
    sys.exit(main())
