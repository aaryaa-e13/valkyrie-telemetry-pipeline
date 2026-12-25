"""Pure parts of the Phase 3 oracle rules R8, R9 (plan section 2.8) and R10, stdlib only.

verify_manifest.py does the Spark reads and passes plain values in here, so the rules
are unit-tested without Spark. Nothing here imports the silver job.

    R8   per Phase 3 control row, the equations of plan 2.5 add up:
             rows_in       = keyless_rows + keyed_rows
             keyed_rows    = dup_in_batch + rejected_rows + late_rows + ontime_rows
             keyless_rows  = dlq_keyless_inserted + dlq_keyless_already_present
             rejected_rows = dlq_keyed_inserted + dlq_keyed_already_present
                             + rejected_dup_of_accepted
             late_rows     = late_inserted + late_already_present + late_dup_of_silver
                             + late_dup_of_dlq
             ontime_rows   = inserted + ontime_already_present + dup_of_late + dup_of_dlq
             sum(reject_counts) = keyless_rows + rejected_rows
         where keyed_rows = keyed_unique + dup_in_batch (BatchCounts).
    R9   whole tables at batch C's recorded cut (addendum B): S, L and D_open pairwise
         disjoint by event_id; no dlq_key twice; no keyed event_id twice in D;
         resolved ids in S or L. (The balances of plan 2.8 are in verify's
         consistency section, which already owned the D2.3 balance.)
    R10  good data is never dead-lettered: no DLQ row carries a run's event id (R10a)
         or sits at offsets only the run wrote (R10b). See r10_verdicts.
    R15  (Phase 4 slice 5b) a valid copy resolves the open DLQ entry. See r15_check.

A control row written before Phase 3 (rules_version NULL) is counted and skipped by
R8, never judged. "Not checkable" is never a PASS.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

MAX_EXAMPLES = 20

# (left side, [terms of the right side]) of each R8 equation; "keyed_rows" is derived.
R8_EQUATIONS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("rows_in", ("keyless_rows", "keyed_rows")),
    ("keyed_rows", ("dup_in_batch", "rejected_rows", "late_rows", "ontime_rows")),
    ("keyless_rows", ("dlq_keyless_inserted_this_attempt", "dlq_keyless_already_present")),
    ("rejected_rows", ("dlq_keyed_inserted_this_attempt", "dlq_keyed_already_present",
                       "rejected_dup_of_accepted")),
    ("late_rows", ("late_inserted_this_attempt", "late_already_present",
                   "late_dup_of_silver", "late_dup_of_dlq")),
    ("ontime_rows", ("inserted_this_attempt", "ontime_already_present", "dup_of_late",
                     "dup_of_dlq")),
)


def r8_row_problems(row: Mapping[str, Any]) -> list[str]:
    """The equations of one Phase 3 control row that do not add up ([] = all hold)."""
    v: dict[str, int] = {}
    missing = []
    for _, terms in R8_EQUATIONS:
        for t in terms:
            if t == "keyed_rows":
                continue
            if row.get(t) is None:
                missing.append(t)
            else:
                v[t] = int(row[t])
    for t in ("rows_in", "keyed_unique"):
        if row.get(t) is None:
            missing.append(t)
        else:
            v[t] = int(row[t])
    if missing:
        return [f"NULL field(s) {sorted(set(missing))}"]
    v["keyed_rows"] = v["keyed_unique"] + v["dup_in_batch"]
    out = []
    for left, terms in R8_EQUATIONS:
        right = sum(v[t] for t in terms)
        if v[left] != right:
            out.append(f"{left} {v[left]} != {' + '.join(terms)} = {right}")
    rc = row.get("reject_counts") or {}
    total = sum(int(x) for x in rc.values())
    if total != v["keyless_rows"] + v["rejected_rows"]:
        out.append(f"sum(reject_counts) {total} != keyless_rows + rejected_rows = "
                   f"{v['keyless_rows'] + v['rejected_rows']}")
    if any(int(x) < 0 for x in v.values()):
        out.append("negative count")
    return out


def r8(rows: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """R8 over control rows: counts, violations and up to MAX_EXAMPLES examples."""
    checked = legacy = violations = 0
    examples: list[dict[str, Any]] = []
    for row in rows:
        if row.get("rules_version") is None:
            legacy += 1
            continue
        checked += 1
        problems = r8_row_problems(row)
        if problems:
            violations += 1
            if len(examples) < MAX_EXAMPLES:
                examples.append({"query_id": row.get("silver_query_id"),
                                 "batch_id": row.get("batch_id"), "problems": problems})
    return {"batches_checked": checked, "legacy_batches_skipped": legacy,
            "violations": violations, "examples": examples}


R9_COUNTS: tuple[tuple[str, str], ...] = (
    ("s_and_d_open", "ids in both silver and D_open"),
    ("l_and_d_open", "ids in both late and D_open"),
    ("s_and_l", "ids in both silver and late"),
    ("duplicate_dlq_keys", "dlq_key values that occur more than once"),
    ("duplicate_keyed_dlq_ids", "keyed event ids that occur more than once in the DLQ"),
    ("resolved_not_accepted", "resolved DLQ ids in neither silver nor late"),
)


def r9_verdict(r9: Mapping[str, Any]) -> tuple[str, list[str]]:
    """'PASS' | 'FAIL' | 'not checkable: <reason>', with one note per failing check.

    The balances ("distinct keyed bronze ids == |S| + |L| + |D_open keyed|", "|D keyless|
    == sum keyless_rows") are judged in verify's consistency section, which already owned
    the D2.3 balance; they are not repeated here, so one fault gives one failing rule."""
    if not r9.get("checkable"):
        return f"not checkable: {r9.get('reason')}", [f"R9 not checkable: {r9.get('reason')}"]
    notes = [f"R9: {r9[k]} {text}" for k, text in R9_COUNTS if int(r9[k]) > 0]
    return ("FAIL" if notes else "PASS"), notes


# --- R10: good data is never dead-lettered (slice 1 fix) --------------------------------
#
# Manifests v1-v3 describe good data only, so no DLQ row may belong to the run.
#   R10a  DLQ rows (any key kind, resolved or not) whose event_id is one of the
#         manifest's ids. Not checkable when the manifest lists no ids.
#   R10b  DLQ rows not caught by R10a at the run's own Kafka offsets. A partition's range
#         [min, max] is the run's OWN range when count == max - min + 1: every offset in
#         it is one of the run's acknowledged messages, so a DLQ row there (keyless or
#         keyed) is the run's message -> FAIL. When count < max - min + 1 other producers
#         wrote inside the range: such rows cannot be attributed, so they are counted and
#         reported as "not checkable" (never a PASS). Not checkable without kafka_offsets
#         (manifest v1).


def own_range(lo: int, hi: int, count: int) -> bool:
    """True when every offset in [lo, hi] is one of the run's `count` messages."""
    return count == hi - lo + 1


def r10_verdicts(r10: Mapping[str, Any]) -> tuple[dict[str, str], list[str]]:
    """{'R10a': v, 'R10b': v} with v 'PASS' | 'FAIL' | 'not checkable: <reason>', + notes.

    r10 keys (verify_manifest.dlq_section):
        ids_listed            int, ids in the manifest
        by_id_rows            int, DLQ rows carrying one of those ids
        by_id_examples        list of dlq_key
        offsets_checkable     bool; offsets_reason str when False
        own_rows / own_keyless / own_examples      rows in own ranges (not by id)
        shared_rows / shared_keyless               rows in ranges shared with others
    """
    verdicts: dict[str, str] = {}
    notes: list[str] = []
    if int(r10.get("ids_listed") or 0) == 0:
        verdicts["R10a"] = "not checkable: the manifest lists no event ids"
        notes.append("R10a not checkable: the manifest lists no event ids")
    elif int(r10["by_id_rows"]) > 0:
        verdicts["R10a"] = "FAIL"
        notes.append(f"R10a: {r10['by_id_rows']} DLQ rows carry this run's event ids: good "
                     f"data rejected (manifest v1-v3): {r10.get('by_id_examples')}")
    else:
        verdicts["R10a"] = "PASS"
    if not r10.get("offsets_checkable"):
        reason = r10.get("offsets_reason")
        verdicts["R10b"] = f"not checkable: {reason}"
        notes.append(f"R10b not checkable: {reason}")
    elif int(r10["own_rows"]) > 0:
        verdicts["R10b"] = "FAIL"
        notes.append(f"R10b: {r10['own_rows']} DLQ rows ({r10['own_keyless']} keyless) at "
                     f"offsets only this run wrote: good data rejected: "
                     f"{r10.get('own_examples')}")
    elif int(r10["shared_rows"]) > 0:
        reason = (f"{r10['shared_rows']} DLQ rows ({r10['shared_keyless']} keyless) in "
                  "offset ranges other producers also wrote; they cannot be attributed")
        verdicts["R10b"] = f"not checkable: {reason}"
        notes.append(f"R10b not checkable: {reason}")
    else:
        verdicts["R10b"] = "PASS"
    return verdicts, notes


# --- slice 2: R10c, R10d, R11, R14 (pure verdicts; verify_manifest does the reads) ------
#
#   R10c  every rejection the manifest expects (v4 bad_data) is in the DLQ under the
#         expected dlq_key (id:<id> or off:<topic>/<p>/<offset>) with the expected
#         reason_code. A missing row, a wrong reason or a wrong key kind -> FAIL.
#         v5 bad copies (Phase 4 slice 5a, D4.4): a bad_first copy expects its row
#         id:<event_id> with its reason_code; a valid_first copy expects NO row (the job
#         counts it as rejected_dup_of_accepted). A row there -> FAIL (`unexpected`).
#   R10d  the flags the manifest expects == the quality_flags on the run's S ∪ L rows:
#         a flagged event carries exactly its flag, every other run row carries none.
#   R11   verify's own gates (streaming/oracle_gates.py) on the run's bronze rows give
#         exactly the run's DLQ rows (dlq_key, reason_code, reasons, rules_version) and
#         exactly the flags on the run's S ∪ L rows.
#   R14   stranded valid copy (addendum A): a keyed D_open id with a consumed bronze copy
#         that passes every hard rule (verify's gates, the DLQ row's rules version), or
#         sum(dup_of_dlq + late_dup_of_dlq) > 0 over Phase 3 batches -> FAIL.
# "Not checkable" is never a PASS.


def r10c_bad_copies(copies: Iterable[tuple[str, str, bool]],
                    actual: Mapping[str, str]) -> dict[str, Any]:
    """R10c's part for v5 bad copies (pure).

    copies: (dlq_key, expected reason_code, expects a row) per listed copy.
    actual: dlq_key -> reason_code of the DLQ rows at the run's offsets.
    """
    out: dict[str, Any] = {"listed": 0, "expect_row": 0, "expect_none": 0, "found": 0,
                           "missing": 0, "wrong_reason": 0, "unexpected": 0, "examples": []}
    for key, reason, want_row in copies:
        out["listed"] += 1
        got = actual.get(key)
        if not want_row:
            out["expect_none"] += 1
            if got is not None:
                out["unexpected"] += 1
                out["examples"].append(f"{key} (valid_first copy): a DLQ row ({got}), "
                                       "expected none")
            continue
        out["expect_row"] += 1
        if got is None:
            out["missing"] += 1
            out["examples"].append(f"{key} (bad_first copy, {reason}) not in DLQ")
        elif got != reason:
            out["wrong_reason"] += 1
            out["examples"].append(f"{key} (bad_first copy): reason {got} != {reason}")
        else:
            out["found"] += 1
    out["examples"] = out["examples"][:MAX_EXAMPLES]
    return out


def r10c_verdict(r: Mapping[str, Any]) -> tuple[str, list[str]]:
    """R10c from verify's counts: expected, missing, wrong_reason, wrong_key_kind, and
    (v5) unexpected: DLQ rows of valid_first bad copies, which must have none."""
    if not r.get("checkable", True):
        return f"not checkable: {r.get('reason')}", [f"R10c not checkable: {r.get('reason')}"]
    bad = {k: int(r.get(k) or 0)
           for k in ("missing", "wrong_reason", "wrong_key_kind", "unexpected")}
    if any(bad.values()):
        return "FAIL", [f"R10c: of {r['expected']} expected rejections, {bad['missing']} are "
                        f"not in the DLQ ({bad['wrong_key_kind']} of them under the other key "
                        f"kind) and {bad['wrong_reason']} have another reason_code; "
                        f"{bad['unexpected']} valid_first bad copies have a DLQ row: "
                        f"{r.get('examples')}"]
    return "PASS", []


def r10d_verdict(r: Mapping[str, Any]) -> tuple[str, list[str]]:
    """R10d from verify's counts: rows_checked, mismatched, null_flags."""
    if not r.get("checkable", True):
        return f"not checkable: {r.get('reason')}", [f"R10d not checkable: {r.get('reason')}"]
    if int(r.get("null_flags") or 0) > 0:
        reason = f"{r['null_flags']} run rows have quality_flags NULL (written before Phase 3)"
        return f"not checkable: {reason}", [f"R10d not checkable: {reason}"]
    if int(r["mismatched"]) > 0:
        return "FAIL", [f"R10d: {r['mismatched']} of the run's {r['rows_checked']} S ∪ L rows "
                        f"carry other flags than the manifest expects: {r.get('examples')}"]
    return "PASS", []


def r11_compare(recomputed_dlq: Mapping[str, tuple], actual_dlq: Mapping[str, tuple],
                recomputed_flags: Mapping[str, tuple[str, ...]],
                actual_flags: Mapping[str, tuple[str, ...] | None]) -> dict[str, Any]:
    """Compare verify's recompute with the job's tables (R11).

    recomputed_dlq / actual_dlq: dlq_key -> (reason_code, reasons tuple, rules_version).
    recomputed_flags: event_id -> flags, for the rows verify's gates accept.
    actual_flags: event_id -> flags (None = NULL) of the run's rows in S ∪ L.
    """
    missing = sorted(set(recomputed_dlq) - set(actual_dlq))
    extra = sorted(set(actual_dlq) - set(recomputed_dlq))
    differ = sorted(k for k in set(recomputed_dlq) & set(actual_dlq)
                    if tuple(recomputed_dlq[k]) != tuple(actual_dlq[k]))
    not_accepted = sorted(set(recomputed_flags) - set(actual_flags))
    not_expected = sorted(set(actual_flags) - set(recomputed_flags))
    flag_differ = sorted(e for e in set(recomputed_flags) & set(actual_flags)
                         if actual_flags[e] is None
                         or tuple(actual_flags[e] or ()) != tuple(recomputed_flags[e]))
    examples = [*(f"{k}: recompute {recomputed_dlq[k]}, not in DLQ" for k in missing),
                *(f"{k}: in DLQ {actual_dlq[k]}, recompute accepts it" for k in extra),
                *(f"{k}: recompute {recomputed_dlq[k]} != DLQ {actual_dlq[k]}" for k in differ),
                *(f"{e}: recompute accepts it, not in S ∪ L" for e in not_accepted),
                *(f"{e}: in S ∪ L, recompute rejects it" for e in not_expected),
                *(f"{e}: flags {actual_flags[e]} != recompute {recomputed_flags[e]}"
                  for e in flag_differ)][:MAX_EXAMPLES]
    return {"dlq_missing": len(missing), "dlq_extra": len(extra), "dlq_differ": len(differ),
            "accepted_missing": len(not_accepted), "accepted_extra": len(not_expected),
            "flags_differ": len(flag_differ), "examples": examples}


def r11_verdict(r: Mapping[str, Any]) -> tuple[str, list[str]]:
    if not r.get("checkable"):
        return f"not checkable: {r.get('reason')}", [f"R11 not checkable: {r.get('reason')}"]
    c = r["compare"]
    keys = ("dlq_missing", "dlq_extra", "dlq_differ", "accepted_missing", "accepted_extra",
            "flags_differ")
    if any(int(c[k]) for k in keys):
        return "FAIL", ["R11: verify's own gates disagree with the job on the run's rows ("
                        + ", ".join(f"{k} {c[k]}" for k in keys) + f"): {c['examples']}"]
    return "PASS", []


def r14_verdict(r: Mapping[str, Any]) -> tuple[str, list[str]]:
    """R14 from verify's counts: stranded ids/copies (bronze scan) and the job's counters."""
    if not r.get("checkable"):
        return f"not checkable: {r.get('reason')}", [f"R14 not checkable: {r.get('reason')}"]
    ids, counter = int(r["stranded_ids"]), int(r["counter_dup_of_dlq"])
    if ids == 0 and counter == 0:
        return "PASS", []
    agree = "the two signals agree" if (ids > 0) == (counter > 0) else \
        "the two signals DISAGREE (a bug in the job's counters or in verify)"
    return "FAIL", [f"R14: {ids} D_open ids have {r['stranded_copies']} consumed bronze "
                    f"copies that pass every hard rule, and the job counted "
                    f"dup_of_dlq + late_dup_of_dlq = {counter}; {agree}: valid events "
                    f"stranded in the DLQ (D3.1): {r.get('examples')}"]


# --- Phase 4 slice 5b: R15, a valid copy resolves the open DLQ entry (D3.1, D4.5) --------
#
#   R15  for a v5 run with bad copies (manifest `bad_copies`):
#        bad_first ids: exactly one row in S ∪ L; the DLQ entry `id:<event_id>` present;
#          exactly one resolution of that entry, `valid_copy`, replay_id NULL,
#          `resolved_to` = the table holding the row, (resolved_query_id,
#          resolved_batch_id) = that row's (silver_query_id, silver_batch_id);
#        valid_first ids: exactly one row in S ∪ L and no resolution (R10c judges "no DLQ
#          row"; that the copy was counted in rejected_dup_of_accepted is checked by
#          e2e.smoke_validcopy, which knows the batches: verify cannot tie a rejected copy's
#          bronze row to a silver batch);
#        no `valid_copy` resolution for a run id the manifest does not list as bad_first.
#        Lake-wide, every run: each `valid_copy` resolution has dlq_key id:<event_id>, no
#        replay id, a resolving (query, batch), its keyed DLQ row, and exactly one stream
#        row (origin NULL) in the table it names, written by that (query, batch).
#        "not checkable" for a run without bad copies, unless the lake-wide part FAILs.

RESOLVED_BY_VALID_COPY = "valid_copy"


def r15_check(bad_copies: Iterable[tuple[str, bool]], run_ids: Iterable[str],
              accepted: Mapping[str, list[tuple[str, str | None, int | None, str | None]]],
              dlq_keys: Iterable[str],
              resolutions: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """R15's findings (pure).

    bad_copies: (event_id, True for bad_first / False for valid_first) per listed copy.
    run_ids: every event id of the run.
    accepted: event_id -> its rows in S ∪ L as (table, silver_query_id, silver_batch_id,
        origin), for every id this rule looks at (the run's and the resolved ones).
    dlq_keys: the keyed DLQ keys present among those this rule looks at.
    resolutions: every resolution row (dlq_key, event_id, resolved_by, resolved_to,
        replay_id, resolved_query_id, resolved_batch_id).
    """
    have_dlq = set(dlq_keys)
    res = list(resolutions)
    by_key: dict[str, list[Mapping[str, Any]]] = {}
    for r in res:
        by_key.setdefault(r["dlq_key"], []).append(r)
    examples: list[str] = []
    out: dict[str, Any] = {"bad_first": 0, "valid_first": 0, "resolved": {"silver": 0, "late": 0},
                           "run_violations": 0, "lake_valid_copy_resolutions": 0,
                           "lake_violations": 0}

    def bad(side: str, text: str) -> None:
        out[f"{side}_violations"] += 1
        if len(examples) < MAX_EXAMPLES:
            examples.append(text)

    def one_row(eid: str) -> tuple[str, str | None, int | None, str | None] | None:
        rows = accepted.get(eid, [])
        if len(rows) != 1:
            bad("run", f"{eid}: in {len(rows)} rows of S ∪ L "
                       f"({[r[0] for r in rows]}), want exactly 1")
            return None
        return rows[0]

    first_ids: set[str] = set()
    for eid, bad_first in bad_copies:
        key = f"id:{eid}"
        mine = by_key.get(key, [])
        if not bad_first:
            out["valid_first"] += 1
            one_row(eid)
            if mine:
                bad("run", f"{key} (valid_first): {len(mine)} resolutions, want none")
            continue
        out["bad_first"] += 1
        first_ids.add(eid)
        row = one_row(eid)
        if key not in have_dlq:
            bad("run", f"{key} (bad_first): no DLQ entry")
        if len(mine) != 1:
            bad("run", f"{key} (bad_first): {len(mine)} resolutions, want exactly 1")
            continue
        r = mine[0]
        if r.get("resolved_by") != RESOLVED_BY_VALID_COPY or r.get("replay_id") is not None:
            bad("run", f"{key}: resolved by {r.get('resolved_by')} (replay "
                       f"{r.get('replay_id')}), want {RESOLVED_BY_VALID_COPY}")
        if row is None:
            continue
        table, q, b, _ = row
        if r.get("resolved_to") != table:
            bad("run", f"{key}: resolved_to {r.get('resolved_to')}, row in {table}")
        if (r.get("resolved_query_id"), r.get("resolved_batch_id")) != (q, b):
            bad("run", f"{key}: resolved by batch ({r.get('resolved_query_id')}, "
                       f"{r.get('resolved_batch_id')}), row from ({q}, {b})")
        elif r.get("resolved_by") == RESOLVED_BY_VALID_COPY and table in out["resolved"]:
            out["resolved"][table] += 1
    run = set(run_ids)
    for r in res:
        if r.get("resolved_by") != RESOLVED_BY_VALID_COPY:
            continue
        eid = r.get("event_id")
        if eid in run and eid not in first_ids:
            bad("run", f"{r['dlq_key']}: a valid_copy resolution for run id {eid}, which the "
                       "manifest does not list as bad_first")
        # lake-wide
        out["lake_valid_copy_resolutions"] += 1
        key = r["dlq_key"]
        if key != f"id:{eid}":
            bad("lake", f"{key}: valid_copy resolution for event {eid}")
        # Phase 5: a replay may bring the valid copy (its schema number was unknown), D5.4.
        by_replay = r.get("replay_id") is not None
        batch = (r.get("resolved_query_id"), r.get("resolved_batch_id"))
        if (batch != (None, None)) if by_replay else (None in batch):
            bad("lake", f"{key}: replay {r.get('replay_id')}, batch "
                        f"({r.get('resolved_query_id')}, {r.get('resolved_batch_id')})")
        if key not in have_dlq:
            bad("lake", f"{key}: valid_copy resolution without its keyed DLQ row")
        rows = accepted.get(eid or "", [])
        if len(rows) != 1:
            bad("lake", f"{key}: in {len(rows)} rows of S ∪ L, want exactly 1")
            continue
        table, q, b, origin = rows[0]
        if by_replay:
            if (table, origin) != (r.get("resolved_to"), "replay"):
                bad("lake", f"{key}: row ({table}, origin {origin}) != resolution "
                            f"({r.get('resolved_to')}, by replay {r.get('replay_id')})")
        elif (table, q, b, origin) != (r.get("resolved_to"), *batch, None):
            bad("lake", f"{key}: row ({table}, {q}, {b}, origin {origin}) != resolution "
                        f"({r.get('resolved_to')}, {r.get('resolved_query_id')}, "
                        f"{r.get('resolved_batch_id')}, origin None)")
    out["violations"] = out["run_violations"] + out["lake_violations"]
    out["examples"] = examples
    return out


def r15_verdict(r: Mapping[str, Any]) -> tuple[str, list[str]]:
    """FAIL on any violation (the run's or the lake's); else not checkable for a run
    without bad copies; else PASS."""
    if not r.get("checkable"):
        return f"not checkable: {r.get('reason')}", [f"R15 not checkable: {r.get('reason')}"]
    if int(r["violations"]) > 0:
        return "FAIL", [f"R15: {r['run_violations']} problems in the run's bad copies and "
                        f"{r['lake_violations']} in the lake's {r['lake_valid_copy_resolutions']}"
                        f" valid_copy resolutions: {r.get('examples')}"]
    if not r.get("run_has_bad_copies"):
        reason = (f"the run has no bad copies (lake-wide: "
                  f"{r['lake_valid_copy_resolutions']} valid_copy resolutions consistent)")
        return f"not checkable: {reason}", [f"R15 not checkable: {reason}"]
    return "PASS", []
