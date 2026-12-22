"""The chaos rounds' judge (Phase 4 slices 7-8, D4.7, D4.8): pure, no Docker, no files.

Every function returns a list of problems; an empty list means OK. Any problem is a STOP (plan
section 4b): the round halts, nothing is re-run. What is only reported (where a stop landed,
"not checkable" verdicts, orphan files, times) never appears here.

Two independent readers judge the data after a round:
  * verify's report (Spark, the oracle rules R0-R15), and
  * `count_problems`: the ids of the manifest counted in rows that were read from the Delta
    logs with pyarrow, no Spark. It finds a lost or doubled event also if verify had a bug.
tests/chaos/test_chaos_judge.py plants a lost event, duplicates and a refused restart in a good
round and checks that `round_problems` fails on each.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from e2e.chaos_plan import HARD, KILL, TERM

# Verify's rules that must PASS for every run of a round. R4/R5 (band labels), R11 (runs with
# copies) and R15 (runs without bad copies) may be "not checkable"; none may FAIL.
MUST_PASS = ("R0", "silver", "R6a", "R6b", "R6c", "R6d", "R8", "R9", "R10a", "R10b", "R10c",
             "R10d", "R12", "R14")
MAY_BE_UNCHECKABLE = ("R4", "R5", "R11", "R15")


# --- one stop --------------------------------------------------------------------------------

def handler_in_place(lines: Iterable[str]) -> bool:
    """Did the job log anything that it logs only after its stop handlers are installed?
    The first such line, "start-up step done" for the lease check, follows them at once."""
    return any('"start-up step done"' in x or '"stop requested"' in x
               or '"start-up refused"' in x for x in lines)


def early_143(rec: Mapping[str, Any]) -> bool:
    """A SIGTERM in the first second or so, before the handlers were in place: exit 143 with
    nothing started and nothing written. REPORTED, not a failure (owner, 2026-12-21)."""
    return (rec["signal"] == TERM and rec["exit_code"] == 143 and not rec["oom_killed"]
            and not rec["handler_in_place"] and not rec["changed"])


def start_problems(rec: Mapping[str, Any]) -> list[str]:
    """Did the job accept this start? (A refused restart is a STOP.)"""
    p = [f"the job refused or failed its start: {x[:300]}" for x in rec.get("refused") or []]
    if rec.get("not_started"):
        p.append(f"the queries did not start: {rec['not_started']}")
    return p


def stop_problems(rec: Mapping[str, Any]) -> list[str]:
    """One start and its stop: the start was accepted, the job was still running when the
    signal was sent, and it ended the way that signal ends it."""
    p = start_problems(rec)
    if rec.get("not_started"):
        return p                       # no signal was sent
    if not rec["running_before"]:
        p.append(f"the job had ended on its own before the stop (exit {rec['exit_code']})")
    if rec["oom_killed"]:
        p.append("the job was OOM killed")
    code = rec["exit_code"]
    if rec["signal"] == KILL and code != 137:
        p.append(f"exit code {code} after SIGKILL, expected 137")
    if rec["signal"] == TERM and code != 0 and not early_143(rec):
        p.append(f"exit code {code} after SIGTERM, expected 0 (143 is accepted only before the "
                 f"handlers are in place, with nothing written: handler_in_place "
                 f"{rec['handler_in_place']}, changed {rec['changed']})")
    p += [f"the lake or a checkpoint does not read after the stop: {x}"
          for x in rec.get("unreadable") or []]
    p += [f"memory line crossed: {x}" for x in (rec.get("memory") or {}).get("over_thresholds")
          or []]
    return p


# --- the data, counted without Spark -------------------------------------------------------

@dataclass(frozen=True)
class Tables:
    """The rows the independent count needs (read with pyarrow after the round)."""

    bronze: Sequence[tuple[int, int]]            # (kafka_partition, kafka_offset), every row
    silver: Sequence[str]                        # event_id, every row
    late: Sequence[str]
    open_dlq: Sequence[str]                      # event_id of open keyed DLQ entries
    control: Sequence[tuple[str, int]]           # (silver_query_id, batch_id), every row


@dataclass(frozen=True)
class SentRun:
    """What a manifest says was delivered."""

    name: str
    ids: frozenset[str]
    messages: int                                          # copies included
    offsets: Mapping[int, tuple[int, int]] = field(default_factory=dict)   # p -> (min, max)


def count_run(run: SentRun, t: Tables) -> dict[str, Any]:
    """One run's ids in S ∪ L and its messages in bronze. Only for runs whose every id has a
    valid message (not a bad-data run, whose bad ids belong in the DLQ)."""
    rows = Counter(x for x in (*t.silver, *t.late) if x in run.ids)
    in_bronze = sum(1 for p, o in t.bronze
                    if p in run.offsets and run.offsets[p][0] <= o <= run.offsets[p][1])
    missing = sorted(run.ids - set(rows))
    twice = sorted(x for x, n in rows.items() if n > 1)
    still_open = sorted(run.ids & set(t.open_dlq))
    return {"run": run.name, "expected": len(run.ids), "found": len(rows),
            "missing": len(missing), "missing_examples": missing[:5],
            "twice": len(twice), "twice_examples": twice[:5],
            "open_in_dlq": len(still_open), "messages": run.messages, "bronze_rows": in_bronze}


def count_problems(c: Mapping[str, Any]) -> list[str]:
    p = []
    if c["missing"] or c["found"] != c["expected"]:
        p.append(f"{c['run']}: LOST: {c['missing']} of {c['expected']} delivered ids are in "
                 f"neither silver nor late: {c['missing_examples']}")
    if c["twice"]:
        p.append(f"{c['run']}: DUPLICATE: {c['twice']} ids have more than one row in silver "
                 f"and late: {c['twice_examples']}")
    if c["open_in_dlq"]:
        p.append(f"{c['run']}: {c['open_in_dlq']} ids of good events are open in the DLQ")
    if c["bronze_rows"] != c["messages"]:
        p.append(f"{c['run']}: {'LOST' if c['bronze_rows'] < c['messages'] else 'DUPLICATE'}: "
                 f"bronze has {c['bronze_rows']} rows for {c['messages']} delivered messages")
    return p


def lake_problems(t: Tables) -> list[str]:
    """No duplicate anywhere in the lake, whatever run it came from."""
    p = []
    for what, rows in (("Kafka offset in bronze", t.bronze), ("event_id in silver", t.silver),
                       ("event_id in late", t.late), ("control row for a batch", t.control)):
        twice = [k for k, n in Counter(rows).items() if n > 1]
        if twice:
            p.append(f"DUPLICATE {what}: {len(twice)} appear more than once: "
                     f"{sorted(twice)[:5]}")
    both = set(t.silver) & set(t.late)
    if both:
        p.append(f"DUPLICATE: {len(both)} ids are in silver and in late: {sorted(both)[:5]}")
    return p


# --- verify's report -------------------------------------------------------------------------

def rule_problems(name: str, exit_code: int, rules: Mapping[str, Any],
                  must_also: Sequence[str] = ()) -> list[str]:
    """`rules`: e2e.orchestrator.rule_verdicts of one run's report."""
    p = []
    if exit_code != 0 or rules.get("result") != "PASS":
        p.append(f"{name}: verify {rules.get('result')} (exit {exit_code})")
    for r in (*MUST_PASS, *must_also):
        if rules.get(r) != "PASS":
            p.append(f"{name}: {r} {rules.get(r)!r}, expected PASS")
    for r in MAY_BE_UNCHECKABLE:
        v = rules.get(r)
        if r not in must_also and v != "PASS" and not str(v).startswith("not checkable"):
            p.append(f"{name}: {r} {v!r}, expected PASS or not checkable")
    return p


def uncheckable(rules: Mapping[str, Any]) -> dict[str, str]:
    """REPORTED: the rules that were not checkable, with their reasons."""
    return {r: str(v) for r, v in rules.items() if str(v).startswith("not checkable")}


# --- the whole round ---------------------------------------------------------------------------

def round_problems(ev: Mapping[str, Any]) -> list[str]:
    """Every problem of a round, from its evidence document (e2e.chaos writes it).

    A round that halted early has no `runs`: then the part that ran is judged, and the
    halt itself is a problem, so an unfinished round can never PASS."""
    p: list[str] = []
    for rec in ev["stops"]:
        p += [f"stop {rec['i']}: {x}" for x in stop_problems(rec)]
    if ev.get("halted"):
        return [*p, f"the round halted: {ev['halted']}"]
    if len(ev["stops"]) != ev["planned_stops"]:
        p.append(f"{len(ev['stops'])} stops ran, {ev['planned_stops']} were planned")
    for name in ("last_start", "final_stop"):
        if not ev.get(name):
            p.append(f"no {name} in the evidence")
    p += [f"last start: {x}" for x in start_problems(ev.get("last_start") or {})]
    p += [f"memory line crossed after the last start: {x}"
          for x in ((ev.get("last_start") or {}).get("memory") or {}).get("over_thresholds")
          or []]
    return p + data_problems(ev)


def data_problems(ev: Mapping[str, Any]) -> list[str]:
    """What must hold after any round: a clean last stop, the lake at rest, every run judged
    by both readers, no duplicate in the lake, gold judged."""
    p: list[str] = []
    fs = ev.get("final_stop") or {}
    if fs and (fs["exit_code"] != 0 or fs["oom_killed"]):
        p.append(f"the final graceful stop: exit {fs['exit_code']}, OOM {fs['oom_killed']}")
    p += [f"not at rest after the round: {x}" for x in ev.get("not_idle") or []]
    if not ev.get("runs"):
        p.append("no run was judged")
    for run in ev.get("runs") or []:
        p += count_problems(run["counts"])
        p += rule_problems(run["name"], run["verify_exit"], run["rules"],
                           run.get("must_also") or ())
        p += list(run.get("own_problems") or [])
        if "kafka" in run:
            p += kafka_problems(run["kafka"])
    p += list(ev.get("lake_problems") if ev.get("lake_problems") is not None
              else ["the lake was not checked for duplicates"])
    p += list(ev.get("gold_problems") if ev.get("gold_problems") is not None
              else ["gold was not judged"])
    return p


# --- round 5: the broker (slice 8, D4.8) -----------------------------------------------------

GRACEFUL_CODES = (0, 143)           # SIGTERM: Kafka's shutdown hook ran; 137 = killed after all
MIN_WAIT_S = 0.5                    # an acknowledgement normally takes milliseconds


def broker_stop_problems(rec: Mapping[str, Any]) -> list[str]:
    """Did this broker stop really happen, the way it was meant to? It counts only if proven
    (owner, 0d): one exit with the right code, no OOM kill, a new start time. And Kafka's end
    offsets may not go back: that would be acknowledged messages gone. This is only the early
    alarm: messages sent since then can hide a small loss. `kafka_side` is the proof."""
    p = []
    want = (137,) if rec["how"] == HARD else GRACEFUL_CODES
    if len(rec["exit_codes"]) != 1 or rec["exit_codes"][0] not in want:
        p.append(f"not proven: exit codes {rec['exit_codes']} in Docker's events, expected one "
                 f"of {list(want)}")
    if rec["oom"]:
        p.append("the broker was OOM killed")
    if not (rec["started_after"] and rec["started_before"]
            and rec["started_after"] > rec["started_before"]):
        p.append(f"not proven: start time {rec['started_before']} -> {rec['started_after']}")
    if rec["answered_after_s"] is None:
        p.append("the broker did not answer again")
    back = {k: (v, (rec["end_after"] or {}).get(k)) for k, v in (rec["end_before"] or {}).items()
            if (rec["end_after"] or {}).get(k, -1) < v}
    if rec["answered_after_s"] is not None and back:
        p.append(f"LOST by Kafka: end offsets went back after the stop: {back}")
    return p


def sending_hits(rec: Mapping[str, Any], sent: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """Did the producer's record show this outage? `sent`: per message its CreateTime (set
    when it was handed to the client) and the time of its delivery report, epoch seconds. A
    message hit the outage if it was created before the broker answered again, its report
    came after the broker's exit, and it waited at least MIN_WAIT_S."""
    waits = [m["delivered"] - m["created"] for m in sent
             if m["created"] <= rec["answered_at"] and m["delivered"] >= rec["down_at"]
             and m["delivered"] - m["created"] >= MIN_WAIT_S]
    return {"exercised": bool(waits), "messages_that_waited": len(waits),
            "longest_wait_s": round(max(waits), 2) if waits else None}


def backlog_hits(messages: int, read_when_stopped: int, read_when_answered: int
                 ) -> dict[str, Any]:
    """Did a broker stop hit the read of a backlog? The rows are counted in bronze's own table
    (owner, 2026-12-22): Spark's checkpoint is written after the table, so it can still call a
    message unread that bronze has already. Exercised: something was still unread when the
    broker answered again. Else the stop came too late: REPORTED, never a failure."""
    return {"unread": messages - read_when_stopped,
            "unread_when_answered": messages - read_when_answered,
            "exercised": messages > read_when_answered}


def job_exit_problems(rec: Mapping[str, Any]) -> list[str]:
    """The job may end with exit 1 because of a broker stop; the harness then starts it
    again. Any other end is a STOP."""
    p = []
    if rec["oom_killed"]:
        p.append("the job was OOM killed")
    if rec["refused"]:
        p.append(f"the job refused its start: {rec['refused']}")
    if rec["exit_code"] != 1 or not rec["during_outage_of"]:
        p.append(f"the job ended on its own with exit {rec['exit_code']}, broker stops during "
                 f"that start: {rec['during_outage_of'] or 'none'}")
    return p


def kafka_side(run: SentRun, in_kafka: Iterable[tuple[int, int, str]], t: Tables
               ) -> dict[str, Any]:
    """The run read back from Kafka (partition, offset, event_id), against its
    acknowledgements and the lake: which side lost what is missing."""
    seen = [x for x in in_kafka if x[0] in run.offsets
            and run.offsets[x[0]][0] <= x[1] <= run.offsets[x[0]][1]]
    kafka_ids, lake = {e for _, _, e in seen}, set(t.silver) | set(t.late)
    gone = sorted(run.ids - kafka_ids)
    job = sorted((run.ids & kafka_ids) - lake)
    return {"run": run.name, "acknowledged_messages": run.messages, "in_kafka": len(seen),
            "ids_missing_in_kafka": len(gone), "missing_in_kafka_examples": gone[:5],
            "of_these_in_the_lake": len(set(gone) & lake),
            "ids_in_kafka_not_in_the_lake": len(job), "not_in_the_lake_examples": job[:5]}


def kafka_problems(c: Mapping[str, Any]) -> list[str]:
    p = []
    if c["ids_missing_in_kafka"]:
        p.append(f"{c['run']}: LOST by Kafka: {c['ids_missing_in_kafka']} acknowledged ids are "
                 f"not in the topic ({c['of_these_in_the_lake']} of them are in the lake: the "
                 f"job read them first): {c['missing_in_kafka_examples']}")
    if c["ids_in_kafka_not_in_the_lake"]:
        p.append(f"{c['run']}: LOST by the job: {c['ids_in_kafka_not_in_the_lake']} acknowledged "
                 f"ids are in Kafka but not in the lake: {c['not_in_the_lake_examples']}")
    if c["in_kafka"] != c["acknowledged_messages"]:
        p.append(f"{c['run']}: Kafka holds {c['in_kafka']} messages in the run's offsets, the "
                 f"simulator got {c['acknowledged_messages']} acknowledgements")
    return p


def broker_round_problems(ev: Mapping[str, Any]) -> list[str]:
    """Every problem of round 5, from its evidence document."""
    p = broker_part_problems(ev)
    if ev.get("halted"):
        return [*p, f"the round halted: {ev['halted']}"]
    return p + broker_count_problems(ev) + not_read_back(ev) + data_problems(ev)


def gate_round_problems(ev: Mapping[str, Any]) -> list[str]:
    """Every problem of round 6: the job's kills as in rounds 1-4, then the broker's restarts
    (ev["broker"]) as in round 5."""
    broker = ev.get("broker")
    p = [f"stop {rec['i']}: {x}" for rec in ev["stops"] for x in stop_problems(rec)]
    p += broker_part_problems(broker or {"stops": [], "job_starts": []})
    if ev.get("halted"):
        return [*p, f"the round halted: {ev['halted']}"]
    if len(ev["stops"]) != ev["planned_stops"]:
        p.append(f"{len(ev['stops'])} stops ran, {ev['planned_stops']} were planned")
    p += (["no broker restarts in the evidence"] if not broker
          else broker_count_problems(broker))
    if not ev.get("final_stop"):
        p.append("no final_stop in the evidence")
    return p + not_read_back(ev) + data_problems(ev)


def broker_part_problems(ev: Mapping[str, Any]) -> list[str]:
    """The broker's stops and the job's starts around them, as far as they ran."""
    p: list[str] = []
    for rec in ev["stops"]:
        p += [f"broker stop {rec['i']}: {x}" for x in broker_stop_problems(rec)]
    for n, rec in enumerate(ev["job_starts"], 1):
        p += [f"job start {n}: {x}" for x in start_problems(rec)]
        p += [f"job start {n}: memory line crossed: {x}"
              for x in (rec.get("memory") or {}).get("over_thresholds") or []]
        if rec.get("ended"):
            p += [f"job start {n}: {x}" for x in job_exit_problems(rec["ended"])]
    return p


def broker_count_problems(ev: Mapping[str, Any]) -> list[str]:
    p: list[str] = []
    if len(ev["stops"]) != ev["planned_stops"]:
        p.append(f"{len(ev['stops'])} broker stops ran, {ev['planned_stops']} were planned")
    if not ev["job_starts"]:
        p.append("no job start in the evidence")
    return p


def not_read_back(ev: Mapping[str, Any]) -> list[str]:
    return [f"{r['name']}: not read back from Kafka" for r in ev.get("runs") or []
            if "kafka" not in r]
