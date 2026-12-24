"""smoke-faults: SIGKILL a job at a write boundary, restart or re-run, judge (D2.6, D3.10).

Silver points (after_read, after_dlq, after_late, after_silver, after_resolutions,
after_control), each:
    1. run A (tiny backfill, ends now) -> bronze + silver catch-up
    2. graceful stop (exit 0 asserted); send, while Spark is down:
         B  new seed, --start-time now - 30 min   -> all late   (by >= ~26 min)
         C  new seed, ends now, sent >= 80 s after A -> on time (by >= 15 s)
         A' A's seed again (re-stamped duplicates of silver rows)
         E  after_dlq only: simulator/config.tiny-dlq.yaml, every event bad (keyless
            not_json + keyed unknown_event_type; a dry-run seed search gives both)
    3. start Spark WITH docker-compose.faults.yml; the hook freezes the first silver
       batch with late + on-time (+ DLQ for after_dlq) rows at the point and writes a
       marker; we then `docker kill --signal KILL` the container
    4. F4, while the job is down: marker, FAULT REACHED line, exit 137 without OOM,
       no fallback, table + checkpoint state as the point claims (the DLQ rows of
       batch N included) -> else exit 6. after_dlq and after_late: `make gold` while
       down must complete at control row N - 1's cut and hold none of the killed
       batch's matches; R13 PASS (addendum B, live)
    5. restart WITHOUT the fault file (env checked: no VALKYRIE_FAULT*), catch-up
    6. F3: verify A, B, C (and E); the guard's exact (T, C, P); batch N re-run; its
       control row (which attempt wrote what, DLQ terms included); row deltas; orphans.
       after_dlq: the DLQ version is still the killed attempt's; G2 `make gold` holds
       B and C, not E; verify E with --gold
    Bad-first pair P (Phase 4 slice 5b, D4.5; `--pair` with after_silver, always with
    after_resolutions): before step 2, P (simulator/config.tiny.yaml, --start-time
    30 min ago, every event with a bad_first copy) is sent with --two-phase
    (e2e.gated_send): its bad copies with the job running, dead-lettered (checked); its
    valid copies are released in step 2, right after the stop and before B, so that
    nothing is written between its two phases (its offsets stay contiguous). Batch N then
    holds them: late, like B. F4 adds: batch N's resolutions while down (none at
    after_silver, one valid_copy per P id at after_resolutions). F3 adds: one valid_copy
    resolution per P id from batch N, resolved_to late; the re-run wrote the resolutions
    after after_silver and none after after_resolutions (the resolutions version); verify
    P: all late, R14 and R15 PASS.
Replay points (replay_after_start, replay_after_data, replay_after_resolutions), each:
    send R (simulator/config.tiny-sea.yaml: exactly one SEA match) with the job up; stop
    it; a CHILD process (`--child replay`) runs e2e.replay_run (it takes the writer
    lease) with the replay in a named spark-batch container under the faults file, and
    SIGKILLs it at the marker. Then F4 (the child's lease left behind, pid dead), the
    gold probe (and the job probe at replay_after_data), the re-run of the same id
    through e2e.replay_run (it takes the stale lease over, D3.10), the exact counts,
    verify R with R12, `docker rm` of the fault container, the job starts normally.
Gold points (gold_after_first_table, gold_after_tables), job stopped, 0 Kafka writes:
    a CHILD (`--child gold`) runs e2e.gold_run with gold in a named spark-gold container;
    SIGKILL at the marker; F4; the gold lease probe; `make gold` again (takes the stale
    gold lease over) resumes run n; exact versions; "up to date"; R13.
inside_bronze (best effort, K1): stop, send D, start, SIGKILL as soon as bronze plans
its batch N, classify (i) planned not in Delta / (ii) in Delta not committed /
(iii) too late; up to 3 attempts; then restart, catch-up, verify D.

Exit codes: 0 pass, 1 a check failed, 2 setup, 3 catch-up, 4 contiguity,
6 the fault did not fire where claimed (or inside_bronze never hit (i)/(ii)).
Spark is always left running WITHOUT the fault env (finally).

Usage:
    python -m e2e.smoke_faults                       # D2.6: the 4 Phase 2 points + bronze
    python -m e2e.smoke_faults --point after_late
    python -m e2e.smoke_faults --point phase3-batch  # slice 5's batch, in its order
    python -m e2e.smoke_faults --point after_dlq,replay_after_start
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from collections import Counter
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from common.delta_log import appended_between, current_version, latest_txn_in_commits
from common.manifest_reader import Manifest, ManifestError, load_manifest
from e2e import catchup
from e2e import faults_check as fc
from e2e import gold_run as gr
from e2e import replay_run as rr
from e2e import smoke_bad as sb
from e2e import smoke_gold as sg
from e2e import smoke_replay as sr
from e2e.docker_ops import (
    CommandError,
    compose_stop_spark,
    compose_up_spark,
    container_logs,
    container_state,
    run_simulator,
)
from e2e.gated_send import GatedSend, GatedSendError
from e2e.orchestrator import (
    EXIT_CONTIGUITY,
    EXIT_PASS,
    EXIT_SETUP,
    EXIT_VERIFY,
    SPARK_CONTAINER,
    Abort,
    Run,
    add_common_args,
    ensure_services,
    rule_verdicts,
    say,
    send_and_wait,
    snapshot,
    verify_report,
    wait_for_silver,
)
from e2e.smoke_late import MemorySampler, memory_stops
from simulator.config import load_config
from simulator.generator import max_timeline_span_ms
from streaming import lease
from streaming.start_guard import read_checkpoint_state

EXIT_NOT_FIRED = 6
FAULTS_FILE = "docker-compose.faults.yml"
TINY = "simulator/config.tiny.yaml"
TINY_DLQ = "simulator/config.tiny-dlq.yaml"
TINY_SEA = "simulator/config.tiny-sea.yaml"
RES_COLUMNS = ("dlq_key", "event_id", "resolved_by", "resolved_to", "replay_id",
               "resolved_query_id", "resolved_batch_id")
POINTS = (*fc.SILVER_POINTS, *fc.REPLAY_POINTS, *fc.GOLD_POINTS, "inside_bronze")
D26_POINTS = ("after_read", "after_late", "after_silver", "after_control", "inside_bronze")
BATCH_ORDER = ("after_dlq", "replay_after_start", "gold_after_first_table",
               "replay_after_data", "gold_after_tables", "replay_after_resolutions",
               "after_read", "after_late", "after_silver", "after_control")
GOLD_WHILE_DOWN = ("after_dlq", "after_late")
PATHS = {"bronze": Path("data/lake/bronze/game_events"),
         "silver": Path("data/lake/silver/game_events"),
         "late": Path("data/lake/silver/late_events"),
         "control": Path("data/lake/_control/silver_batches"),
         "dlq": Path("data/lake/silver/dead_letter"),
         "resolutions": Path("data/lake/_control/dlq_resolutions"),
         "replays": Path("data/lake/_control/replays")}
CUT_TABLES = ("silver", "late", "dlq", "resolutions")
DLQ_COLUMNS = ("silver_query_id", "silver_batch_id", "event_id", "key_kind",
               "kafka_partition", "kafka_offset", "reason_code", "dlq_key", "raw_value",
               "rules_version")
REPLAY_COLUMNS = ("replay_id", "phase", "silver_version", "late_version", "dlq_version",
                  "resolutions_version")
RUNS_COLUMNS = ("run_id", "phase", "cut_source", "silver_version", "late_version",
                "dlq_version", "resolutions_version")
CHILD_TIMEOUT_S = 900.0
SILVER_CP, BRONZE_CP = Path("data/checkpoints/silver"), Path("data/checkpoints/bronze")
FAULT_ROOT = Path("data/faults")
W_S = 60
# Run A's longest span on the tiny config: its computed bound, 138 s (Phase 4 slice 3). It was
# 125 s, from dry runs; 23 of 300 seeds span more (up to 134.1 s), and a 138 s run A would have
# left C only 2 s on time. C's wait below needs the bound, not a sample.
MAX_TIMELINE_S = max_timeline_span_ms(load_config(TINY, env={})) / 1000
C_MARGIN_S = 15
B_AGO = timedelta(minutes=30)
MARKER_TIMEOUT_S = 240.0
BRONZE_ATTEMPTS = 3


# --- docker helpers ------------------------------------------------------------------

def preflight() -> None:
    env_file = Path(".env")
    if os.environ.get("COMPOSE_FILE") or (
            env_file.exists() and "COMPOSE_FILE" in env_file.read_text(encoding="utf-8")):
        raise Abort(EXIT_SETUP, "COMPOSE_FILE is set (shell or .env): refusing, it could load "
                                "the fault file into normal runs")


def fault_env_in_container() -> list[str]:
    res = subprocess.run(["docker", "inspect", "--format", "{{json .Config.Env}}",
                          SPARK_CONTAINER], capture_output=True, text=True, timeout=20)
    try:
        env = json.loads(res.stdout) or []
    except ValueError:
        return []
    return [e for e in env if e.startswith("VALKYRIE_FAULT")]


def up_with_faults(point: str, tag: str) -> None:
    env = {**os.environ, "VALKYRIE_FAULT_POINT": point, "VALKYRIE_FAULT_TAG": tag}
    res = subprocess.run(["docker", "compose", "-f", "docker-compose.yml", "-f", FAULTS_FILE,
                          "--profile", "spark", "up", "-d", "spark"], env=env,
                         capture_output=True, text=True, timeout=300)
    if res.returncode != 0:
        raise Abort(EXIT_SETUP, f"could not start Spark with the fault file:\n{res.stderr}")


def up_normal() -> list[str]:
    """Start Spark from the default compose file; returns its fault env (must be [])."""
    res = compose_up_spark()
    if res.returncode != 0:
        raise Abort(EXIT_SETUP, f"could not start Spark:\n{res.stderr.strip()}")
    return fault_env_in_container()


def kill_spark() -> float:
    t = time.time()
    subprocess.run(["docker", "kill", "--signal", "KILL", SPARK_CONTAINER],
                   capture_output=True, text=True, timeout=30)
    return t


def stop_gracefully() -> None:
    compose_stop_spark()
    st = container_state(SPARK_CONTAINER)
    if st.running or st.exit_code != 0:
        raise Abort(EXIT_SETUP, f"graceful stop failed: {st.describe(datetime.now(UTC))}")


def wait_for_bronze_rows(v_before: int | None, n: int, timeout: float = 180.0) -> None:
    """Until bronze's Delta log has added n rows since v_before (no status file)."""
    deadline = time.monotonic() + timeout
    while True:
        v = current_version(PATHS["bronze"])
        if v is not None and v_before is not None and v > v_before and \
                appended_between(PATHS["bronze"], v_before, v).rows >= n:
            return
        if time.monotonic() > deadline or not container_state(SPARK_CONTAINER).running:
            raise Abort(3, f"bronze did not add {n} rows after the restart (version {v})")
        time.sleep(1.0)


def save_evidence(args: argparse.Namespace, name: str, text: str) -> None:
    """Write evidence next to --json-summary at once (a later crash cannot lose it)."""
    if args.json_summary:
        args.json_summary.parent.mkdir(parents=True, exist_ok=True)
        (args.json_summary.parent / name).write_text(text + "\n", encoding="utf-8")


def wait_stopped(timeout: float = 60.0) -> catchup.ContainerState:
    deadline = time.monotonic() + timeout
    while True:
        st = container_state(SPARK_CONTAINER)
        if not st.running or time.monotonic() > deadline:
            return st
        time.sleep(0.2)


# --- sending while Spark is down ----------------------------------------------------------

def send(seed: int, extra: list[str], label: str, manifest_dir: Path,
         config: str = TINY) -> Manifest:
    before = set(manifest_dir.glob(f"run_*_seed{seed}.json"))
    res = run_simulator(config, seed, extra, stream=False)
    if res.returncode != 0:
        tail = "\n".join((res.stdout + res.stderr).splitlines()[-15:])
        raise Abort(EXIT_SETUP, f"simulator ({label}) exited {res.returncode}:\n{tail}")
    found = sorted(set(manifest_dir.glob(f"run_*_seed{seed}.json")) - before)
    if len(found) != 1:
        raise Abort(EXIT_SETUP, f"{label}: expected one new manifest, found {found}")
    try:
        m = load_manifest(found[0])
    except (ManifestError, OSError) as exc:
        raise Abort(EXIT_SETUP, f"{label}: unusable manifest: {exc}") from exc
    assert m.kafka_offsets is not None
    problems = catchup.check_contiguity(m.kafka_offsets)
    if problems:
        raise Abort(EXIT_CONTIGUITY, f"{label}: offsets not contiguous: {problems}")
    say(f"      {label}: {m.events_delivered} events, seed {seed}, {m.path.name}")
    return m


def ids(m: Manifest) -> set[str]:
    return set(m.event_ids)


def match_ids(m: Manifest) -> set[str]:
    return {match for match, _ in m.event_pairs}


def expected_dlq(m: Manifest) -> dict[fc.DlqKey, str]:
    """E's expected DLQ rows: key -> reason (keyed by event id, keyless by offset)."""
    bad = m.bad_data
    if bad is None or bad.bad_events is None:
        raise Abort(EXIT_SETUP, f"{m.path}: no bad_data list")
    out: dict[fc.DlqKey, str] = {}
    for eid, b in bad.bad_events.items():
        if b.expected_class != "dlq":
            raise Abort(EXIT_SETUP, f"{m.path}: {eid} is not a DLQ event ({b.kind})")
        key: fc.DlqKey = (("id", eid) if b.expected_key_kind == "id"
                          else ("off", (b.kafka_partition, b.kafka_offset)))
        out[key] = b.expected_code
    return out


# --- one silver point -------------------------------------------------------------------------

def control_rows() -> list[dict[str, Any]]:
    return fc.live_rows(PATHS["control"], [
        "silver_query_id", "batch_id", "late_rows", "ontime_rows", "in_initial_snapshot",
        "late_dup_of_silver", "dup_of_late", "late_inserted_this_attempt",
        "inserted_this_attempt", "watermark_used", "watermark_delay_s",
        "batch_max_clamped_event_time",
        # Phase 3 (D3.4)
        "rules_version", "keyless_rows", "rejected_rows", "rejected_dup_of_accepted",
        "dlq_keyless_inserted_this_attempt", "dlq_keyless_already_present",
        "dlq_keyed_inserted_this_attempt", "dlq_keyed_already_present",
        "dup_of_dlq", "late_dup_of_dlq", "reject_counts",
        "silver_version", "late_version", "dlq_version", "resolutions_version"])


def table_versions() -> dict[str, int | None]:
    return {t: current_version(PATHS[t]) for t in CUT_TABLES}


def gold_versions() -> dict[str, int | None]:
    return {k: current_version(v) for k, v in sg.GOLD.items() if k != "runs"}


def gold_match_ids() -> set[str]:
    return {r["match_id"] for r in fc.live_rows(sg.GOLD["match_results"], ["match_id"])}


def jsonable(row: dict[str, Any] | None) -> dict[str, Any]:
    return {k: (str(v) if isinstance(v, datetime) else v) for k, v in (row or {}).items()}


def gold_while_down(point: str, n: int, q: str, a: Manifest, absent: set[str],
                    beyond: dict[str, int | None], out: dict[str, Any]) -> list[str]:
    """Plan 4.1 / Q3: `make gold` while the job is down after its kill at batch N."""
    ctl = [r for r in control_rows() if r["silver_query_id"] == q and r["batch_id"] == n - 1]
    want_cut = fc.cut_of(ctl[0]) if len(ctl) == 1 else {}
    want_source = f"control {q}/{n - 1}"
    rep = asdict(gr.run(gr.docker_run_gold, gr.Paths(), gold_running=gr.docker_gold_running))
    f = rep.get("gold") or {}
    present = match_ids(a)
    got = gold_match_ids()
    problems = fc.gold_while_down_problems(f, rep.get("exit_code"), want_source, want_cut,
                                           beyond, got, present, absent)
    out["gold_while_down"] = {**sg._summary_gold(rep), "want_source": want_source,
                              "want_cut": want_cut, "beyond": beyond,
                              "present_missing": sorted(present - got),
                              "absent_found": sorted(absent & got)}
    say(f"      gold while down: exit {rep.get('exit_code')}, {f.get('status')}, run "
        f"{f.get('run_id')} at {f.get('cut_source')} {f.get('cut')}; beyond {beyond}")
    if not problems:
        _, report = sg._verify(a, ["--layer", "gold"])
        problems += sg.judge_r13(report, want_source=want_source, want_run=f.get("run_id"))
        out["gold_while_down"]["r13"] = sg.r13_of(report)[0]
    return [f"gold while down ({point}): {x}" for x in problems]


def expected_wm(ctl: list[dict[str, Any]], q: str, n: int) -> Any:
    maxima = [r["batch_max_clamped_event_time"] for r in ctl
              if r["silver_query_id"] == q and r["batch_id"] < n
              and r["batch_max_clamped_event_time"] is not None]
    return max(maxima) - timedelta(seconds=W_S) if maxima else None


def send_pair_phase1(seed: int, args: argparse.Namespace, out: dict[str, Any]) -> GatedSend:
    """Phase 4 slice 5b: P's bad copies with the job running, until each is in the DLQ."""
    start_p = (datetime.now(UTC) - B_AGO).replace(microsecond=0)
    v0 = current_version(PATHS["bronze"])
    gs = GatedSend(TINY, seed, ["--bad-copy-fraction", "1", "--bad-copy-order", "bad_first",
                                "--start-time", start_p.isoformat().replace("+00:00", "Z")],
                   args.manifest_dir)
    try:
        info = gs.wait_phase1()
        wait_for_bronze_rows(v0, int(info["messages"]))
        wait_for_silver(args, False)
        keys = {r["dlq_key"] for r in fc.live_rows(PATHS["dlq"], ["dlq_key"])}
        missing = sorted(f"id:{e}" for e in info["event_ids"] if f"id:{e}" not in keys)
    except GatedSendError as exc:
        gs.kill()
        raise Abort(EXIT_SETUP, f"P: {exc}") from exc
    except BaseException:
        gs.kill()
        raise
    out["pair_phase1"] = {"seed": seed, "messages": info["messages"],
                          "ids": len(info["event_ids"]), "missing_in_dlq": missing}
    say(f"      P: {info['messages']} bad copies sent, seed {seed}; "
        f"{len(info['event_ids']) - len(missing)} of {len(info['event_ids'])} in the DLQ")
    if missing:
        gs.kill()
        raise Abort(EXIT_SETUP, f"P: bad copies not dead-lettered before the stop: {missing[:5]}")
    return gs


def finish_pair(gs: GatedSend) -> Manifest:
    """Release P's valid copies (the job is down) and load P's manifest."""
    try:
        gs.release()
        m = gs.finish()
    except GatedSendError as exc:
        gs.kill()
        raise Abort(EXIT_SETUP, f"P: {exc}") from exc
    assert m.kafka_offsets is not None
    problems = catchup.check_contiguity(m.kafka_offsets)
    if problems:
        raise Abort(EXIT_CONTIGUITY, f"P: offsets not contiguous: {problems}")
    say(f"      P: {m.events_delivered} valid copies sent ({m.messages_delivered} messages "
        f"in all), {m.path.name}")
    return m


def send_while_down(seeds: dict[str, int], gs: GatedSend | None, t_a_end: float,
                    args: argparse.Namespace, a_config: str
                    ) -> tuple[Manifest, Manifest, Manifest, Manifest | None]:
    """Step 2: stop the job, then send P's valid copies (if any), B, C and A' while it is
    down. Returns (B, C, A', P). Each send's offsets are checked for contiguity.

    P's second phase goes right after the stop, before any other send: a run's offsets
    are contiguous only when nothing else is written between its two phases (S5b.2,
    docs/WHAT_BROKE.md). Batch N is the same either way: all of it is sent while down."""
    try:
        stop_gracefully()
        snapshot(args.status_path)
        p = finish_pair(gs) if gs is not None else None
        start_b = (datetime.now(UTC) - B_AGO).replace(microsecond=0)
        b = send(seeds["B"], ["--start-time", start_b.isoformat().replace("+00:00", "Z")],
                 "B", args.manifest_dir)
        wait_s = t_a_end + MAX_TIMELINE_S - W_S + C_MARGIN_S - time.time()
        if wait_s > 0:
            say(f"      waiting {wait_s:.0f} s so that C is on time by >= {C_MARGIN_S} s")
            time.sleep(wait_s)
        c = send(seeds["C"], [], "C", args.manifest_dir)
        a2 = send(seeds["A"], [], "A'", args.manifest_dir, a_config)
    except BaseException:
        if gs is not None:                    # P may still wait at its gate: end it
            gs.kill()
        raise
    return b, c, a2, p


def run_silver_point(point: str, args: argparse.Namespace, out: dict[str, Any]) -> None:
    t0 = time.monotonic()
    base = int(time.time() * 1000)
    seeds = {"A": base, "B": base + 1, "C": base + 2, "P": base + 4}
    pair = point == "after_resolutions" or (args.pair and point in fc.PAIR_POINTS)
    tag = f"{point}-{base}"
    say(f"\n===== {point} (tag {tag}){' with the bad-first pair P' if pair else ''} =====")
    ensure_services(start_spark=True)
    if fault_env_in_container():
        raise Abort(EXIT_SETUP, "the running Spark container has VALKYRIE_FAULT* set")
    before = fc.lake_state(PATHS)
    out["lake_before"] = before

    say("[1] run A (backfill, ends now), wait for bronze + silver")
    run_a = Run(mode="smoke", seed=seeds["A"], summary={})
    # A and A' stay on the tiny config (the smoke mode moved to config.smoke.yaml in slice
    # 6a): A' must repeat A's event ids, and the points were pinned with this timeline.
    a_args = argparse.Namespace(**{**vars(args), "config": args.config or TINY})
    a = send_and_wait(run_a, a_args, 90.0, False, key="A_")
    t_a_end = time.time()
    gs: GatedSend | None = None
    if pair:
        say("[1b] P, first phase: its bad copies (30 min ago) with the job running")
        gs = send_pair_phase1(seeds["P"], args, out)
    say("[2] graceful stop; while down, send " + ("P's valid copies, then " if pair else "")
        + "B (30 min ago), C (on time), A' (A again)")
    b, c, a2, pm = send_while_down(seeds, gs, t_a_end, args, a_args.config)
    sends = [("A", a), ("B", b), ("C", c), ("A2", a2)]
    if pm is not None:
        sends.append(("P", pm))
    p_ids = ids(pm) if pm is not None else set()
    late_ids = ids(b) | p_ids
    e: Manifest | None = None
    want_dlq: dict[fc.DlqKey, str] = {}
    if point == "after_dlq":
        found = sb.search_seed(base + 3, TINY_DLQ)
        if found.seed is None:
            raise Abort(EXIT_SETUP, f"E: no seed covers {found.missing}")
        out["e_seed_search"] = {"seed": found.seed, "tried": found.tried,
                                "coverage": found.coverage}
        e = send(found.seed, [], "E", args.manifest_dir, TINY_DLQ)
        want_dlq = expected_dlq(e)
        sends.append(("E", e))
    k1 = sum(1 for k in want_dlq if k[0] == "off")
    k2 = len(want_dlq) - k1
    reject_counts = dict(Counter(want_dlq.values()))
    out["runs"] = {k: {"manifest": str(m.path), "events": m.events_delivered}
                   for k, m in sends}
    out["expected_dlq"] = {"keyless": k1, "keyed": k2, "reject_counts": reject_counts}
    if ids(a2) != ids(a):
        raise Abort(EXIT_SETUP, "A' has different event ids than A")

    say(f"[3] start Spark WITH {FAULTS_FILE} (point {point}); wait for the marker")
    v_bronze_before = current_version(PATHS["bronze"])
    sampler = MemorySampler(f"smoke-faults {point}")
    marker_path = FAULT_ROOT / tag / f"{point}.reached"
    try:
        up_with_faults(point, tag)
        deadline = time.monotonic() + MARKER_TIMEOUT_S
        while not marker_path.exists():
            st = container_state(SPARK_CONTAINER)
            if not st.running or time.monotonic() > deadline:
                logs = container_logs(SPARK_CONTAINER, tail=40)
                raise Abort(EXIT_NOT_FIRED, f"{point}: no marker after "
                            f"{time.monotonic() - deadline + MARKER_TIMEOUT_S:.0f} s; container "
                            f"{st.describe(datetime.now(UTC))}\n" + "\n".join(logs))
            time.sleep(0.05)
        t_kill = kill_spark()
        st = wait_stopped()
        marker = json.loads(marker_path.read_text(encoding="utf-8"))
        killed_logs = container_logs(SPARK_CONTAINER)          # before the container is replaced
        save_evidence(args, f"{tag}.killed-container.log", "\n".join(killed_logs))
        save_evidence(args, f"{tag}.state.json", json.dumps(
            {"exit_code": st.exit_code, "oom_killed": st.oom_killed, "marker": marker,
             "lake": fc.lake_state(PATHS), "files": fc.checkpoint_batch(
                 SILVER_CP, int(marker["batch_id"]))}, default=str))
        n = int(marker["batch_id"])
        q = read_checkpoint_state(SILVER_CP).query_id or ""
        say(f"      marker: batch {n}, late {marker['late_rows']}, on time "
            f"{marker['ontime_rows']}; SIGKILL sent; container {st.describe(datetime.now(UTC))}")

        say("[4] F4 while the job is down: did it fire where claimed?")
        down = fc.lake_state(PATHS)
        files = fc.checkpoint_batch(SILVER_CP, n)
        late = fc.live_rows(PATHS["late"], ["event_id", "silver_query_id", "silver_batch_id"])
        silver = fc.live_rows(PATHS["silver"], ["event_id", "silver_query_id",
                                                "silver_batch_id"])
        not_fired = fc.fired_problems(point, marker, killed_logs, st.exit_code, st.oom_killed)
        not_fired += fc.down_state_problems(point, n, q, late_ids, ids(c), late, silver,
                                            control_rows(), files)
        dlq_down = fc.live_rows(PATHS["dlq"], DLQ_COLUMNS[:-2])
        not_fired += fc.dlq_batch_problems(n, q, dlq_down, want_dlq)
        if pair:
            res_down = fc.live_rows(PATHS["resolutions"], RES_COLUMNS)
            not_fired += fc.resolution_problems(
                n, q, res_down, p_ids if point == "after_resolutions" else set())
        versions_down = table_versions()
        out["versions_down"] = versions_down
        out.update(batch=n, query_id=q, marker=marker, kill_at=t_kill,
                   killed_container={"exit_code": st.exit_code, "oom_killed": st.oom_killed},
                   lake_down=down, delta_down=fc.deltas(before, down), silver_batch_files=files)
        say(f"      exit {st.exit_code}, OOMKilled {st.oom_killed}; offsets/{n} "
            f"{files['offsets']}, commits/{n} {files['commits']}")
        say(f"      down vs before (K2/K3): {fc.deltas(before, down)}")
        if not_fired:
            raise Abort(EXIT_NOT_FIRED, f"{point} did not fire where claimed:\n  "
                        + "\n  ".join(not_fired), short="; ".join(not_fired))
        if point in GOLD_WHILE_DOWN:
            say("[4b] make gold while the job is down: control row N - 1's cut, no match "
                "of the killed batch (addendum B, live)")
            beyond = ({"dlq": versions_down["dlq"]} if point == "after_dlq"
                      else {"late": versions_down["late"]})
            absent = match_ids(b) | match_ids(c) | (match_ids(e) if e else set())
            gproblems = gold_while_down(point, n, q, a, absent, beyond, out)
            if gproblems:
                raise Abort(EXIT_VERIFY, "\n  ".join(gproblems), short="; ".join(gproblems))

        say("[5] restart WITHOUT the fault file; catch-up")
        t_restart = time.time()
        env_left = up_normal()
        out["fault_env_after_restart"] = env_left
        if env_left:
            raise Abort(EXIT_VERIFY, f"restarted container still has {env_left}")
        # Not the bronze status file: its listener may not have run before the SIGKILL.
        # First bronze's Delta log must hold all of B, C, A'; only then is bronze's
        # current version the one silver must pass (wait_for_silver reads it once).
        wait_for_bronze_rows(v_bronze_before, len(ids(b)) + len(ids(c)) + len(ids(a2))
                             + (len(ids(e)) if e else 0) + len(p_ids))
        wait_for_silver(args, False)
    finally:
        memory = sampler.stop()
    out["memory"] = memory
    out["memory_stops"] = memory_stops(memory, None)

    say("[6] F3: verify A, B, C; guard; replayed batch; control row")
    new_logs = container_logs(SPARK_CONTAINER, since=t_restart)
    problems: list[str] = []
    if fc.log_records(new_logs, "FAULT INJECTION ACTIVE"):
        problems.append("the restarted process logged FAULT INJECTION ACTIVE")
    guards = fc.log_records(new_logs, "start-up state")
    s_guard = next((g for g in guards if g.get("logger") == "streaming.silver"), None)
    b_guard = next((g for g in guards if g.get("logger") == "streaming.bronze"), None)
    out["guards"] = {"silver": s_guard, "bronze": b_guard}
    problems += fc.guard_problems(point, n, s_guard, b_guard)
    rerun = [r for r in fc.log_records(new_logs, "silver batch") if r.get("batch_id") == n]
    if len(rerun) != 1:
        problems.append(f"{len(rerun)} 'silver batch' lines for batch {n} after the restart "
                        "(want 1: Spark re-runs it)")
    ctl = control_rows()
    mine = sorted(r["batch_id"] for r in ctl if r["silver_query_id"] == q)
    if mine != list(range(mine[0], mine[-1] + 1)) or len(mine) != len(set(mine)):
        problems.append(f"control rows of {q} are not exactly one per batch")
    row_n = [r for r in ctl if r["silver_query_id"] == q and r["batch_id"] == n]
    if len(row_n) != 1:
        problems.append(f"{len(row_n)} control rows for batch {n} (want exactly 1)")
    problems += fc.control_row_problems(point, row_n[0] if row_n else None, len(late_ids),
                                        len(ids(c)), len(ids(a)), expected_wm(ctl, q, n),
                                        (k1, k2), reject_counts)
    out["control_row_n"] = jsonable(row_n[0] if row_n else None)
    if pair:
        problems += fc.resolution_problems(n, q, fc.live_rows(PATHS["resolutions"], RES_COLUMNS),
                                           p_ids)
        v_res = current_version(PATHS["resolutions"])
        # after_silver: the re-run wrote them (one commit); after_resolutions: none.
        want_res = versions_down["resolutions"] + (1 if point == "after_silver" else 0) \
            if versions_down["resolutions"] is not None else None
        out["resolutions_version"] = {"down": versions_down["resolutions"], "after": v_res,
                                      "want": want_res}
        if v_res != want_res:
            problems.append(f"resolutions version {versions_down['resolutions']} -> {v_res} "
                            f"on the re-run, want {want_res}")
        if row_n and row_n[0].get("resolutions_version") != v_res:
            problems.append(f"control row {n} resolutions_version "
                            f"{row_n[0].get('resolutions_version')} != {v_res}")
    if point == "after_dlq":
        v_dlq = current_version(PATHS["dlq"])
        out["dlq_version_after"] = v_dlq
        if v_dlq != versions_down["dlq"]:
            problems.append(f"DLQ version {versions_down['dlq']} -> {v_dlq} on the re-run "
                            "(want no commit: the rows were already there)")
        if row_n and row_n[0].get("dlq_version") != versions_down["dlq"]:
            problems.append(f"control row {n} dlq_version {row_n[0].get('dlq_version')} != "
                            f"the killed attempt's DLQ version {versions_down['dlq']}")
    verdicts: dict[str, Any] = {}
    rules: dict[str, Any] = {}               # slice 6: every rule's verdict, per run
    checks = [("A", a, "silver", True), ("B", b, "late", False), ("C", c, "silver", False)]
    if pm is not None:
        checks.append(("P", pm, "late", False))
    for name, m, expect, dup_ok in checks:
        _, rep = verify_report(m, fail_on_duplicates=not dup_ok)
        problems += fc.run_problems(name, rep, expect, len(ids(m)))
        if name == "P":
            r = rule_verdicts(rep)
            r15 = ((rep.get("silver") or {}).get("dlq") or {}).get("r15") or {}
            out["verify_p"] = {"R14": r.get("R14"), "R15": r.get("R15"),
                               "resolved": r15.get("resolved")}
            for rule in ("R14", "R15", "R10c"):
                if r.get(rule) != "PASS":
                    problems.append(f"P: {rule} {r.get(rule)!r}, want PASS")
            if r15.get("resolved") != {"silver": 0, "late": len(p_ids)}:
                problems.append(f"P: R15 resolved {r15.get('resolved')}, want all "
                                f"{len(p_ids)} to late")
        verdicts[name] = ((rep.get("silver") or {}).get("oracle") or {}).get("verdicts")
        rules[name] = rule_verdicts(rep)
        if name == "A" and (rep.get("max_copies_of_one_id"), rep.get("missing_ids")) != (2, 0):
            problems.append(f"A: bronze should hold every A id twice: {rep.get('missing_ids')} "
                            f"missing, max copies {rep.get('max_copies_of_one_id')}")
        if rep.get("duplicate_kafka_offsets") or rep.get("null_kafka_offset_rows"):
            problems.append(f"{name}: R0 failed in bronze")
    if e is not None:
        say("[7] G2: make gold after the recovery (B, C in; E out); verify E with --gold")
        g2 = asdict(gr.run(gr.docker_run_gold, gr.Paths(), gold_running=gr.docker_gold_running))
        out["g2"] = sg._summary_gold(g2)
        problems += [f"G2: {x}" for x in sg.judge_gold_run(g2, want="completed")]
        got = gold_match_ids()
        missing = (match_ids(b) | match_ids(c)) - got
        if missing:
            problems.append(f"G2: B/C matches missing: {sorted(missing)}")
        if match_ids(e) & got:
            problems.append(f"G2: E's matches in gold: {sorted(match_ids(e) & got)}")
        _, rep_e = sg._verify(e, ["--gold"])
        out["verify_e"] = summarize_verify_e(rep_e)
        problems += [f"E: {x}" for x in judge_e(rep_e)]
        problems += [f"E: {x}" for x in sg.judge_r13(
            rep_e, want_run=(g2.get("gold") or {}).get("run_id"))]
    out["verdicts"] = verdicts
    out["rules"] = rules
    after = fc.lake_state(PATHS)
    out["lake_after"] = after
    out["delta"] = fc.deltas(before, after)
    n_e = len(ids(e)) if e else 0
    n_p = len(p_ids)
    out["expected_rows_delta"] = {"bronze": 2 * len(ids(a)) + len(ids(b)) + len(ids(c)) + n_e
                                  + 2 * n_p,
                                  "silver": len(ids(a)) + len(ids(c)), "late": len(late_ids),
                                  "dlq": k1 + k2 + n_p, "resolutions": n_p}
    for t, d in out["expected_rows_delta"].items():
        if out["delta"][t]["rows"] != d:
            problems.append(f"{t} rows grew {out['delta'][t]['rows']}, expected {d}")
    problems += orphan_problems(out["delta"])
    out["seconds"] = round(time.monotonic() - t0, 1)
    say(f"      before -> after (K2/K3): {out['delta']}; control rows "
        f"+{out['delta']['control']['rows']}")
    for x in out["memory_stops"]:
        say(f"STOP (memory): {x}")
    if problems:
        raise Abort(EXIT_VERIFY, f"{point} failed:\n  " + "\n  ".join(problems),
                    short="; ".join(problems))
    say(f"PASS {point}: batch {n}; B {len(ids(b))} -> late, C {len(ids(c))} -> silver, A' +0"
        + (f", E {k1} keyless + {k2} keyed -> DLQ" if e else "")
        + (f", P {n_p} valid copies -> late, {n_p} valid_copy resolutions" if pair else "")
        + f"; one control row per batch; {out['seconds']} s")


def orphan_problems(delta: dict[str, dict[str, int]]) -> list[str]:
    """K3: no kill may leave a data file with rows that no commit lists. An orphan whose
    footer does not read may have held rows, so it counts as a problem too (D4.7)."""
    return ([f"{t}: {d['orphan_files_with_rows']} new orphan files with rows"
             for t, d in delta.items() if d.get("orphan_files_with_rows")]
            + [f"{t}: {d['orphan_files_unreadable']} new unreadable orphan files (they may "
               f"have held rows)" for t, d in delta.items() if d.get("orphan_files_unreadable")])


def judge_e(report: dict[str, Any]) -> list[str]:
    """E (every event bad): verify PASS and every Phase 3 rule PASS. smoke-bad's evidence
    table does not apply: batch N also holds B, C and A' (its piece 3 is about a batch
    of one run). The exact DLQ rows of E were checked from the Delta log (F4 piece 4)."""
    sv = report.get("silver") or {}
    v = (sv.get("dlq") or {}).get("verdicts") or {}
    out = []
    if report.get("result") != "PASS":
        out.append(f"verify {report.get('result')}: {report.get('notes')}")
    out += [f"{r} {v.get(r)}" for r in sb.RULES if v.get(r) != "PASS"]
    return out


def summarize_verify_e(report: dict[str, Any]) -> dict[str, Any]:
    sv = report.get("silver") or {}
    dl = sv.get("dlq") or {}
    return {"result": report.get("result"), "verdicts": dl.get("verdicts"),
            "dlq_rows_for_run": dl.get("dlq_rows_for_run"),
            "r13": sg.r13_of(report)[0], "rules": rule_verdicts(report)}


# --- slice 5: replay and gold points (a child holds the lease; a named container) ---------

def launch_and_kill(service: str, point: str, tag: str, name: str, cmd: list[str],
                    log_path: Path) -> tuple[int, str]:
    """Run `cmd` in `service` under the faults file as container `name` (no --rm, so it
    can be inspected), wait for the marker, SIGKILL the container, return (exit, output).
    The compose client's output goes to a file: a full pipe could stall the job."""
    env = {**os.environ, "VALKYRIE_FAULT_POINT": point, "VALKYRIE_FAULT_TAG": tag}
    marker = FAULT_ROOT / tag / f"{point}.reached"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("w", encoding="utf-8") as fh:
        proc = subprocess.Popen(
            ["docker", "compose", "-f", "docker-compose.yml", "-f", FAULTS_FILE,
             "--profile", "batch", "run", "--name", name, "-T", service, *cmd],
            env=env, stdout=fh, stderr=subprocess.STDOUT, text=True)
        deadline = time.monotonic() + MARKER_TIMEOUT_S
        while not marker.exists() and proc.poll() is None and time.monotonic() < deadline:
            time.sleep(0.05)
        if proc.poll() is None:
            subprocess.run(["docker", "kill", "--signal", "KILL", name], capture_output=True,
                           text=True, timeout=30)
        code = proc.wait(timeout=180)
    return code, log_path.read_text(encoding="utf-8", errors="replace")


def child_main(args: argparse.Namespace) -> int:
    """`--child replay|gold`: run the operator wrapper (it takes the lease in THIS
    process) with the job under the faults file; print one CHILD line and exit, so the
    lease's pid is dead afterwards (what a crashed `make replay` / `make gold` leaves)."""
    point, tag, name, log_path = (args.child_point, args.child_tag, args.child_name,
                                  Path(args.child_log))
    if args.child == "replay":
        paths = rr.Paths()
        ops = rr.docker_ops(paths)
        ops.run_replay = lambda rid, v, reasons: launch_and_kill(
            "spark-batch", point, tag, name,
            ["python", "-m", "streaming.replay", "--replay-id", rid, "--rules-version",
             str(v), "--reasons", ",".join(reasons)], log_path)
        report: dict[str, Any] = asdict(rr.run(args.replay_id, sr.RULES_VERSION, sr.REASONS,
                                               ops, paths))
    else:
        report = asdict(gr.run(lambda token: launch_and_kill(
            "spark-gold", point, tag, name,
            ["python", "-m", "streaming.gold", "--token", token], log_path), gr.Paths()))
    print("CHILD " + json.dumps({**report, "pid": os.getpid()}, default=str), flush=True)
    return 0


def run_child(kind: str, point: str, tag: str, name: str, log_path: Path,
              replay_id: str | None = None) -> dict[str, Any]:
    cmd = [sys.executable, "-m", "e2e.smoke_faults", "--child", kind, "--child-point", point,
           "--child-tag", tag, "--child-name", name, "--child-log", str(log_path)]
    if replay_id:
        cmd += ["--replay-id", replay_id]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=CHILD_TIMEOUT_S)
    line = next((x for x in reversed(res.stdout.splitlines()) if x.startswith("CHILD ")), None)
    if res.returncode != 0 or line is None:
        raise Abort(EXIT_SETUP, f"child {kind} exited {res.returncode} without a report:\n"
                    + "\n".join((res.stdout + res.stderr).splitlines()[-20:]))
    return dict(json.loads(line[len("CHILD "):]))


def killed_evidence(args: argparse.Namespace, point: str, tag: str, name: str
                    ) -> tuple[dict[str, Any] | None, catchup.ContainerState, list[str]]:
    """Marker, the named container's state and logs; saved at once (pieces 1-3)."""
    marker_path = FAULT_ROOT / tag / f"{point}.reached"
    marker = (json.loads(marker_path.read_text(encoding="utf-8"))
              if marker_path.exists() else None)
    st = container_state(name)
    logs = container_logs(name)
    save_evidence(args, f"{tag}.killed-container.log", "\n".join(logs))
    res = subprocess.run(["docker", "inspect", "--format", "{{json .State}}", name],
                         capture_output=True, text=True, timeout=20)
    save_evidence(args, f"{tag}.inspect.json", res.stdout.strip())
    return marker, st, logs


def remove_fault_container(name: str, out: dict[str, Any]) -> None:
    """Approved (Q5): `docker rm` of the harness's own stopped fault container, after its
    inspect output and logs are saved."""
    res = subprocess.run(["docker", "rm", name], capture_output=True, text=True, timeout=60)
    out["container_removed"] = res.returncode == 0
    if res.returncode != 0:
        say(f"      WARNING: docker rm {name} failed: {res.stderr.strip()}")


STARTED_MARGIN_S = 2.0


def startup_state(logs: list[str]) -> dict[str, Any]:
    """Where a job start is, from its own log lines (pure; slice 5 run 1, WHAT_BROKE).

    A start counts as done only at `tables ready` plus a `query started` line for bronze
    and for silver, not at the silver guard's `start-up state` line (logged earlier): the
    fault points need both queries running. (Until Phase 4 slice 4 a `docker stop` before
    that also exited 143; since D4.3 the job stops during start-up with exit 0.)"""
    guard = [r for r in fc.log_records(logs, "start-up state")
             if r.get("logger") == "streaming.silver"]
    started = {r.get("name") for r in fc.log_records(logs, "query started")}
    refused = [x for x in logs if "start-up refused" in x or "failed to start" in x]
    return {"mode": guard[0].get("mode") if guard else None,
            "tables_ready": bool(fc.log_records(logs, "tables ready")),
            "queries_started": sorted(x for x in started if x),
            "refused": refused[:2],
            "done": bool(fc.log_records(logs, "tables ready"))
                    and {"bronze", "silver"} <= started}


def start_job_and_check_guard(timeout: float = 240.0) -> dict[str, Any]:
    """The job starts normally after a replay: silver guard `resume`, no lease refusal,
    and it is fully started (so a graceful stop right after gives exit 0)."""
    t = time.time()
    env_left = up_normal()
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        st = startup_state(container_logs(SPARK_CONTAINER, since=t))
        running = container_state(SPARK_CONTAINER).running
        if st["done"] or st["refused"] or not running:
            if st["done"]:
                time.sleep(STARTED_MARGIN_S)   # the handler follows the 2nd start() at once
            return {**st, "running": container_state(SPARK_CONTAINER).running,
                    "fault_env": env_left}
        time.sleep(1.0)
    return {**startup_state(container_logs(SPARK_CONTAINER, since=t)),
            "running": container_state(SPARK_CONTAINER).running, "fault_env": env_left,
            "timeout": True}


def dlq_open_sea() -> tuple[set[str], int]:
    """(open SEA event ids, open keyed bad_enum entries of rules v1), read from the logs."""
    res_keys = {r["dlq_key"] for r in fc.live_rows(PATHS["resolutions"], ["dlq_key"])}
    sea: set[str] = set()
    open_enum = 0
    for r in fc.live_rows(PATHS["dlq"], DLQ_COLUMNS):
        if r["key_kind"] != "event_id" or r["dlq_key"] in res_keys:
            continue
        if r["reason_code"] == "bad_enum" and (r["rules_version"] or 0) < sr.RULES_VERSION:
            open_enum += 1
        try:
            if json.loads(r["raw_value"]).get("region") == "SEA":
                sea.add(r["event_id"])
        except (ValueError, AttributeError, TypeError):
            continue
    return sea, open_enum


def replayed_rows(rid: str) -> tuple[set[str], set[str]]:
    """(ids in S ∪ L written by replay `rid`, event ids of its resolutions)."""
    rows = [r for t in ("silver", "late")
            for r in fc.live_rows(PATHS[t], ["event_id", "origin", "replay_id"])]
    s_l = {r["event_id"] for r in rows if r["origin"] == "replay" and r["replay_id"] == rid}
    res = {r["event_id"] for r in fc.live_rows(PATHS["resolutions"], ["event_id", "replay_id"])
           if r["replay_id"] == rid}
    return s_l, res


def lease_problems(path: Path, holder: str | None, child_pid: int) -> list[str]:
    held = lease.read(path)
    if held is None:
        return [f"no lease at {path} while down"]
    p = []
    if holder is not None and held.holder != holder:
        p.append(f"lease {path.name} held by {held.holder}, expected {holder}")
    if held.pid != child_pid or lease.pid_alive(held.pid):
        p.append(f"lease pid {held.pid}: expected the dead child's {child_pid}")
    return p


def run_replay_point(point: str, args: argparse.Namespace, out: dict[str, Any],
                     ctx: dict[str, Any]) -> None:
    t0 = time.monotonic()
    base = int(time.time() * 1000)
    tag = f"{point}-{base}"
    name = f"valkyrie-fault-{point}-{base}"
    rid = f"rf-{point}-{base}"
    say(f"\n===== {point} (tag {tag}, replay {rid}) =====")
    ensure_services(start_spark=True)
    before = fc.lake_state(PATHS)
    sea_before, _ = dlq_open_sea()
    if sea_before:
        raise Abort(EXIT_SETUP, f"{len(sea_before)} open SEA rows from earlier runs: the "
                    "replay would move them too")
    say("[1] send R (tiny-sea: one SEA match) with the job up; wait for silver")
    r_args = argparse.Namespace(**{**vars(args), "config": TINY_SEA})
    r = send_and_wait(Run(mode="smoke", seed=base, summary={}), r_args, 90.0, False, key="R_")
    bad = r.bad_data
    if bad is None or bad.bad_events is None:
        raise Abort(EXIT_SETUP, f"{r.path}: no bad_data list")
    sea_ids = {eid for eid, b in bad.bad_events.items() if b.kind == "new_region"}
    open_sea, open_enum = dlq_open_sea()
    out.update(manifest=str(r.path), events=r.events_delivered, sea_events=len(sea_ids),
               open_bad_enum_before=open_enum, replay_id=rid)
    if not sea_ids or open_sea != sea_ids:
        raise Abort(EXIT_SETUP, f"open SEA rows {len(open_sea)} != the run's SEA events "
                    f"{len(sea_ids)}")
    say("[2] stop the job; the child runs make replay's wrapper; SIGKILL at the marker")
    stop_gracefully()
    log_path = (args.json_summary.parent if args.json_summary else FAULT_ROOT) / \
        f"{tag}.client.log"
    child = run_child("replay", point, tag, name, log_path, rid)
    out["child"] = {k: child.get(k) for k in ("exit_code", "replay_exit", "lease", "pid",
                                              "refused")}
    marker, st, logs = killed_evidence(args, point, tag, name)
    say(f"      child exit {child.get('exit_code')}, replay exit {child.get('replay_exit')}, "
        f"lease {child.get('lease')!r}; container {st.describe(datetime.now(UTC))}")

    say("[3] F4 while the replay is down")
    paths = rr.Paths()
    replays = [x for x in fc.live_rows(PATHS["replays"], REPLAY_COLUMNS)
               if x["replay_id"] == rid]
    versions_down = table_versions()
    replayed, resolved = replayed_rows(rid)
    held = lease.read(paths.lease)
    not_fired = fc.fired_problems(point, marker, logs, st.exit_code, st.oom_killed)
    if marker and marker.get("id") != rid:
        not_fired.append(f"marker id {marker.get('id')} != {rid}")
    not_fired += fc.replay_down_problems(point, rid, replays, held.holder if held else None,
                                         versions_down, replayed, resolved, sea_ids)
    not_fired += lease_problems(paths.lease, rid, int(child.get("pid") or -1))
    out.update(marker=marker, killed_container={"exit_code": st.exit_code,
                                                "oom_killed": st.oom_killed},
               versions_down=versions_down, down={"replays": [jsonable(x) for x in replays],
                                                  "replayed": len(replayed),
                                                  "resolved": len(resolved)})
    save_evidence(args, f"{tag}.state.json", json.dumps(
        {k: out.get(k) for k in ("marker", "killed_container", "versions_down", "down")},
        default=str))
    if not_fired:
        raise Abort(EXIT_NOT_FIRED, f"{point} did not fire where claimed:\n  "
                    + "\n  ".join(not_fired), short="; ".join(not_fired))

    say("[4] probes while down: make gold refuses (writer lease)"
        + ("; the job refuses to start" if point == "replay_after_data" else ""))
    problems: list[str] = []
    g0 = gold_versions()
    gp = asdict(gr.run(gr.docker_run_gold, gr.Paths()))
    problems += sg.judge_gold_probe(gp, rid, g0, gold_versions(), lives=False)
    out["gold_probe"] = {"exit_code": gp.get("exit_code"), "refused": gp.get("refused")}
    if point == "replay_after_data":
        jp = sr.lease_probe(paths, rid)
        out["job_probe"] = jp
        problems += sr.judge_probe(jp, rid)
    if problems:
        raise Abort(EXIT_VERIFY, "probes: " + "; ".join(problems))

    say(f"[5] recovery: make replay with the same id ({rid}); it takes the stale lease over")
    rec = asdict(rr.run(rid, sr.RULES_VERSION, sr.REASONS, rr.docker_ops(paths), paths))
    fields = rec.get("replay") or {}
    out["recovery"] = {"exit_code": rec.get("exit_code"), "lease": rec.get("lease"),
                       "takeover": rec.get("takeover"), "counts": fields.get("counts"),
                       "resumed": fields.get("resumed"), "before": fields.get("before"),
                       "after": fields.get("after"),
                       "heap_bytes": fields.get("jvm_heap_peak_bytes")}
    problems += sr.judge_replay(rec, rid, again=False)
    tk = rec.get("takeover") or {}
    if (tk.get("stale") or {}).get("holder") != rid or \
            (tk.get("stale") or {}).get("pid") != child.get("pid"):
        problems.append(f"no takeover of the child's stale lease: {tk}")
    replays = [x for x in fc.live_rows(PATHS["replays"], REPLAY_COLUMNS)
               if x["replay_id"] == rid]
    problems += fc.replay_recovery_problems(point, rid, fields, replays, len(sea_ids),
                                            versions_down)
    if lease.read(paths.lease) is not None:
        problems.append("the writer lease is still there after the re-run")

    say("[6] verify R (job stopped): R8-R12, R14; the SEA match resolved by this id")
    code, report = verify_report(r)
    out["verify"] = summarize_verify_e(report)
    jcode, jp2, ev = sr.judge_after(report, bad, rid, fields)
    out["evidence"] = ev
    problems += jp2
    remove_fault_container(name, out)
    say("[7] the job starts normally (guard resume, no lease refusal)")
    guard = start_job_and_check_guard()
    out["job_after"] = guard
    if guard.get("mode") != "resume" or not guard.get("done") or not guard.get("running") \
            or guard.get("fault_env"):
        problems.append(f"the job did not start normally: {guard}")
    out["delta"] = fc.deltas(before, fc.lake_state(PATHS))
    problems += orphan_problems(out["delta"])
    out["seconds"] = round(time.monotonic() - t0, 1)
    ctx["last_manifest"] = r
    if problems:
        raise Abort(EXIT_VERIFY if jcode in (EXIT_PASS, EXIT_VERIFY) else jcode,
                    f"{point} failed:\n  " + "\n  ".join(problems), short="; ".join(problems))
    c = fields.get("counts") or {}
    say(f"PASS {point}: {rid} resumed; passed {c.get('passed')} ({c.get('to_silver')} silver, "
        f"{c.get('to_late')} late), already_present {c.get('already_present')}, "
        f"resolutions {c.get('resolutions_inserted')}; {out['seconds']} s")


def run_gold_point(point: str, args: argparse.Namespace, out: dict[str, Any],
                   ctx: dict[str, Any]) -> None:
    t0 = time.monotonic()
    base = int(time.time() * 1000)
    tag = f"{point}-{base}"
    name = f"valkyrie-fault-{point}-{base}"
    say(f"\n===== {point} (tag {tag}) =====")
    ensure_services(start_spark=False)
    manifest = ctx.get("last_manifest")
    if manifest is None:
        raise Abort(EXIT_SETUP, f"{point} needs a replay point before it (its cut and its "
                    "manifest for verify); see BATCH_ORDER")
    if container_state(SPARK_CONTAINER).running:
        stop_gracefully()
    before = fc.lake_state({**PATHS, **{k: v for k, v in sg.GOLD.items()}})
    say("[1] the child runs make gold's wrapper; SIGKILL at the marker")
    log_path = (args.json_summary.parent if args.json_summary else FAULT_ROOT) / \
        f"{tag}.client.log"
    child = run_child("gold", point, tag, name, log_path)
    out["child"] = {k: child.get(k) for k in ("exit_code", "gold_exit", "lease", "pid",
                                              "token", "refused")}
    status = (child.get("gold") or {}).get("status")
    if child.get("exit_code") == 0 and status == "up_to_date":
        raise Abort(EXIT_SETUP, f"{point}: gold was up to date (no new cut since the last "
                    "run), nothing to kill")
    marker, st, logs = killed_evidence(args, point, tag, name)
    say(f"      child exit {child.get('exit_code')}, gold exit {child.get('gold_exit')}, "
        f"lease {child.get('lease')!r}; container {st.describe(datetime.now(UTC))}")

    say("[2] F4 while gold is down")
    n = int((marker or {}).get("id") or -1)
    runs = fc.live_rows(sg.GOLD["runs"], RUNS_COLUMNS)
    started = [x for x in runs if x["run_id"] == n and x["phase"] == "started"]
    txn_down = {t: fc.gold_txn_versions(sg.GOLD[t])
                for t in ("match_results", "champion_patch_stats")}
    gv_down = gold_versions()
    gpaths = gr.Paths()
    held = lease.read(gpaths.gold_lease)
    not_fired = fc.fired_problems(point, marker, logs, st.exit_code, st.oom_killed)
    not_fired += fc.gold_down_problems(point, n, runs, txn_down,
                                       held.holder if held else None, child.get("token"))
    not_fired += lease_problems(gpaths.gold_lease, None, int(child.get("pid") or -1))
    out.update(marker=marker, run_id=n, killed_container={"exit_code": st.exit_code,
                                                          "oom_killed": st.oom_killed},
               txn_down=txn_down, gold_versions_down=gv_down,
               started_cut=fc.cut_of(started[0]) if started else None)
    save_evidence(args, f"{tag}.state.json", json.dumps(
        {k: out.get(k) for k in ("marker", "killed_container", "txn_down",
                                 "gold_versions_down", "started_cut")}, default=str))
    if not_fired:
        raise Abort(EXIT_NOT_FIRED, f"{point} did not fire where claimed:\n  "
                    + "\n  ".join(not_fired), short="; ".join(not_fired))

    say("[3] probe while down: make gold without the takeover rule refuses (gold lease)")
    problems: list[str] = []
    probe = asdict(gr.run(gr.docker_run_gold, gpaths))
    out["gold_probe"] = {"exit_code": probe.get("exit_code"), "refused": probe.get("refused")}
    if probe.get("exit_code") != 2 or "gold lease" not in (probe.get("refused") or "") or \
            probe.get("gold_exit") is not None or gold_versions() != gv_down:
        problems.append(f"gold lease probe: {out['gold_probe']}")

    say("[4] recovery: make gold (takes the stale gold lease over, resumes run n)")
    rec = asdict(gr.run(gr.docker_run_gold, gpaths, gold_running=gr.docker_gold_running))
    fields = rec.get("gold") or {}
    out["recovery"] = {**sg._summary_gold(rec), "lease": rec.get("lease"),
                       "takeover": rec.get("takeover"),
                       "match_results_version": fields.get("match_results_version"),
                       "champion_patch_stats_version":
                           fields.get("champion_patch_stats_version")}
    tk = rec.get("takeover") or {}
    if rec.get("exit_code") != 0 or rec.get("lease") != "released":
        problems.append(f"re-run exit {rec.get('exit_code')}, lease {rec.get('lease')!r}")
    if (tk.get("stale") or {}).get("holder") != child.get("token") or \
            (tk.get("stale") or {}).get("pid") != child.get("pid"):
        problems.append(f"no takeover of the child's stale gold lease: {tk}")
    runs = fc.live_rows(sg.GOLD["runs"], RUNS_COLUMNS)
    txn_after = {t: fc.gold_txn_versions(sg.GOLD[t])
                 for t in ("match_results", "champion_patch_stats")}
    gv_after = gold_versions()
    problems += fc.gold_recovery_problems(point, n, fields, out["started_cut"] or {}, runs,
                                          txn_down, txn_after, gv_down, gv_after)
    if lease.read(gpaths.gold_lease) is not None:
        problems.append("the gold lease is still there after the re-run")

    say("[5] make gold again: up to date, 0 versions; verify --layer gold (R13)")
    v0 = gold_versions()
    g3 = asdict(gr.run(gr.docker_run_gold, gpaths, gold_running=gr.docker_gold_running))
    v1 = gold_versions()
    out["g3"] = {**sg._summary_gold(g3), "versions_before": v0, "versions_after": v1}
    problems += sg.judge_up_to_date(g3, v0, v1)
    _, report = sg._verify(manifest, ["--layer", "gold"])
    out["r13"] = {k: v for k, v in sg.r13_of(report)[1].items() if k != "counts"}
    problems += sg.judge_r13(report, want_run=n)
    remove_fault_container(name, out)
    out["delta"] = fc.deltas(before, fc.lake_state({**PATHS, **dict(sg.GOLD)}))
    problems += orphan_problems(out["delta"])
    out["seconds"] = round(time.monotonic() - t0, 1)
    if problems:
        raise Abort(EXIT_VERIFY, f"{point} failed:\n  " + "\n  ".join(problems),
                    short="; ".join(problems))
    say(f"PASS {point}: run {n} resumed at {fields.get('cut_source')}; match_results v"
        f"{fields.get('match_results_version')}, stats v"
        f"{fields.get('champion_patch_stats_version')}; {out['seconds']} s")


# --- inside_bronze (best effort) ----------------------------------------------------------------

def run_bronze_point(args: argparse.Namespace, out: dict[str, Any]) -> None:
    t0 = time.monotonic()
    say("\n===== inside_bronze (best effort, K1) =====")
    attempts: list[dict[str, Any]] = []
    out["attempts"] = attempts
    for k in range(1, BRONZE_ATTEMPTS + 1):
        ensure_services(start_spark=True)
        before = fc.lake_state(PATHS)
        stop_gracefully()
        baseline, _ = snapshot(args.status_path)
        p0 = fc.newest_batch(BRONZE_CP / "offsets")
        v_before = current_version(PATHS["bronze"])
        d = send(int(time.time() * 1000), [], f"D{k}", args.manifest_dir)
        sampler = MemorySampler(f"smoke-faults inside_bronze {k}")
        try:
            res = compose_up_spark()
            if res.returncode != 0:
                raise Abort(EXIT_SETUP, f"could not start Spark:\n{res.stderr}")
            deadline = time.monotonic() + MARKER_TIMEOUT_S
            while (fc.newest_batch(BRONZE_CP / "offsets") or -1) <= (p0 or -1):
                if time.monotonic() > deadline or not container_state(SPARK_CONTAINER).running:
                    raise Abort(EXIT_SETUP, "bronze never planned a batch after the start")
                time.sleep(0.01)
            kill_spark()
            st = wait_stopped()
            killed_logs = container_logs(SPARK_CONTAINER)
            n = fc.newest_batch(BRONZE_CP / "offsets")
            assert n is not None
            files = fc.checkpoint_batch(BRONZE_CP, n)
            qid = read_checkpoint_state(BRONZE_CP).query_id or ""
            txn, _ = latest_txn_in_commits(PATHS["bronze"], qid)
            state = fc.classify_bronze(n, files, txn)
            down = fc.lake_state(PATHS)
            att = {"attempt": k, "manifest": str(d.path), "events": d.events_delivered,
                   "batch": n, "files": files, "bronze_txn": txn, "state": state,
                   "exit_code": st.exit_code, "oom_killed": st.oom_killed,
                   "delta_down": fc.deltas(before, down),
                   "fallback": bool(fc.log_records(killed_logs, "FAULT FALLBACK"))}
            attempts.append(att)
            say(f"      attempt {k}: batch {n}, offsets {files['offsets']}, commits "
                f"{files['commits']}, txn {txn} -> state ({state}); exit {st.exit_code}")
            t_restart = time.time()
            env_left = up_normal()
            if env_left:
                raise Abort(EXIT_VERIFY, f"restarted container has {env_left}")
            wait_for_bronze_rows(v_before, d.events_delivered)
            wait_for_silver(args, False)
        finally:
            att_mem = sampler.stop()
        problems: list[str] = []
        att["memory"] = att_mem
        att["memory_stops"] = memory_stops(att_mem, None)
        if st.exit_code != 137 or st.oom_killed:
            problems.append(f"killed container exit {st.exit_code}, OOMKilled {st.oom_killed}")
        bg = next((g for g in fc.log_records(container_logs(SPARK_CONTAINER, since=t_restart),
                                              "start-up state")
                   if g.get("logger") == "streaming.bronze"), None)
        att["bronze_guard"] = bg
        want = {"i": (n - 1, n - 1), "ii": (n, n - 1), "iii": (n, n)}.get(state)
        got = (bg or {}).get("table_txn"), (bg or {}).get("checkpoint_committed")
        if (bg or {}).get("mode") != "resume" or (want is not None and got != want):
            problems.append(f"bronze guard {got} mode {(bg or {}).get('mode')}, expected "
                            f"resume with (T, C) = {want}")
        _, rep = verify_report(d, fail_on_duplicates=True)
        att["rules"] = rule_verdicts(rep)      # slice 6a S2: every rule, PASS or FAIL
        if rep.get("result") != "PASS" or rep.get("missing_ids") or rep.get("duplicate_rows"):
            problems.append(f"D{k}: verify {rep.get('result')}: {rep.get('notes')}")
        v_after = current_version(PATHS["bronze"])
        assert v_before is not None and v_after is not None
        added = appended_between(PATHS["bronze"], v_before, v_after).rows
        att["bronze_rows_added_log"] = added
        if added != d.events_delivered:
            problems.append(f"bronze Delta log added {added} rows, the run has "
                            f"{d.events_delivered}")
        att["delta_after"] = fc.deltas(before, fc.lake_state(PATHS))
        if problems:
            raise Abort(EXIT_VERIFY, "inside_bronze failed:\n  " + "\n  ".join(problems),
                        short="; ".join(problems))
        if state in ("i", "ii"):
            out["hit"] = state
            out["seconds"] = round(time.monotonic() - t0, 1)
            say(f"PASS inside_bronze: state ({state}) on attempt {k}; replay correct; "
                f"{out['seconds']} s")
            return
    out["seconds"] = round(time.monotonic() - t0, 1)
    raise Abort(EXIT_NOT_FIRED, f"inside_bronze: neither (i) nor (ii) hit in {BRONZE_ATTEMPTS} "
                "attempts (every kill landed after commits/N); each replay was still checked",
                short="inside_bronze not hit (K1: report and ask)")


def parse_points(spec: str) -> list[str]:
    """`all` (D2.6: the 4 Phase 2 points + inside_bronze), `phase3-batch` (slice 5's batch,
    BATCH_ORDER) or a comma list of points, run in the order given."""
    if spec == "all":
        return list(D26_POINTS)
    if spec == "phase3-batch":
        return list(BATCH_ORDER)
    points = [x.strip() for x in spec.split(",") if x.strip()]
    bad = [x for x in points if x not in POINTS]
    if bad or not points:
        raise argparse.ArgumentTypeError(f"unknown points {bad}; known: {list(POINTS)}, "
                                         "all, phase3-batch")
    return points


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="VALKYRIE smoke-faults (SIGKILL at write boundaries)")
    add_common_args(p)
    p.add_argument("--point", default="all",
                   help="all (D2.6), phase3-batch (D3.10), or a comma list of points")
    p.add_argument("--pair", action="store_true",
                   help="add the bad-first pair P (after_silver; implied for "
                        "after_resolutions). Phase 4 slice 5b, D4.5")
    p.add_argument("--child", choices=["replay", "gold"], help=argparse.SUPPRESS)
    p.add_argument("--child-point", help=argparse.SUPPRESS)
    p.add_argument("--child-tag", help=argparse.SUPPRESS)
    p.add_argument("--child-name", help=argparse.SUPPRESS)
    p.add_argument("--child-log", help=argparse.SUPPRESS)
    p.add_argument("--replay-id", help=argparse.SUPPRESS)
    p.set_defaults(silver_timeout=180.0)      # includes a JVM restart
    args = p.parse_args(argv)
    if args.child:
        return child_main(args)
    try:
        points = parse_points(args.point)
    except argparse.ArgumentTypeError as exc:
        p.error(str(exc))
    if args.pair and [x for x in points if x not in fc.PAIR_POINTS]:
        p.error(f"--pair works with {list(fc.PAIR_POINTS)} only, not "
                f"{[x for x in points if x not in fc.PAIR_POINTS]}")
    code = EXIT_PASS
    summary: dict[str, Any] = {"mode": "smoke-faults", "points": {}, "order": points}
    ctx: dict[str, Any] = {}
    try:
        preflight()
        ensure_services(start_spark=True)
        summary["lake_start"] = fc.lake_state(PATHS)
        say(f"lake before the first fault run (K2/K3): {json.dumps(summary['lake_start'])}")
        for point in points:
            out: dict[str, Any] = {}
            summary["points"][point] = out
            if point == "inside_bronze":
                run_bronze_point(args, out)
            elif point in fc.REPLAY_POINTS:
                run_replay_point(point, args, out, ctx)
            elif point in fc.GOLD_POINTS:
                run_gold_point(point, args, out, ctx)
            else:
                run_silver_point(point, args, out)
            out["result"] = "PASS"
            say(f"POINT {json.dumps({point: out}, default=str, separators=(',', ':'))}")
            if out.get("memory_stops") or any(a.get("memory_stops")
                                              for a in out.get("attempts", [])):
                raise Abort(EXIT_VERIFY, f"memory stop line crossed at {point}")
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
    except Exception as exc:  # noqa: BLE001 - a bug in this script: report, restart Spark
        import traceback

        code = EXIT_VERIFY
        say(f"\nFAIL (exit {code}): smoke-faults crashed:\n{traceback.format_exc()}")
        summary["error"] = f"crash: {exc!r}"
    finally:
        if lease.read(rr.Paths().lease) is not None:
            summary["spark_left_running"] = False
            say("the writer lease is held: Spark NOT restarted (a replay must finish first)")
        elif not container_state(SPARK_CONTAINER).running or fault_env_in_container():
            try:
                left = up_normal()
                summary["spark_left_running"] = not left
            except (Abort, CommandError) as exc:
                summary["spark_left_running"] = False
                say(f"could not restart Spark ({exc}). Start it with: make spark-up")
        else:
            summary["spark_left_running"] = True
    summary.update(result="PASS" if code == 0 else "FAIL", exit_code=code)
    line = json.dumps(summary, default=str, separators=(",", ":"))
    if args.json_summary:
        args.json_summary.parent.mkdir(parents=True, exist_ok=True)
        args.json_summary.write_text(line + "\n", encoding="utf-8")
    say(f"SUMMARY {line}")
    return code


if __name__ == "__main__":
    sys.exit(main())
