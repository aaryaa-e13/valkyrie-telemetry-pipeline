"""R12: the replay audit, judged by verify, independent of streaming/replay.py (D3.8).

Pure functions over plain Python data; streaming/verify_manifest.replay_section collects
the inputs (Spark reads, time travel to each replay's cuts, the Delta log's commitInfo)
and verify's own stdlib gates (streaming/oracle_gates.py) re-decide every selected entry.
Slice 3 plan, section 6.1:

    R12a  every replay id: exactly one `started` row, at most one `completed`; a started
          replay without its completed row is incomplete (FAIL: re-run the same id)
    R12b  after - before == the replay's resolutions per class: |S| and |L| (recomputed at
          the two cuts by time travel, and as recorded) and D_open per reason
    R12c  each replay resolution's id is in exactly one of S or L, as resolved_to says,
          with origin 'replay' and that replay_id; dlq_key == id:<event_id>
    R12d  the class follows the entry's own batch watermark (late iff event_time <=
          watermark_used), that watermark equals the control row's wm for (query, batch),
          and the row keeps the entry's silver_query_id / silver_batch_id
    R12e  every origin 'replay' row has a resolution by the same replay; stream rows have
          origin and replay_id NULL
    R12f  no dlq_key twice in resolutions
    R12g  verify's gates under the target version accept every resolved entry and reject
          every selected entry left open (selection recomputed at the before cut); the
          replayed row's quality_flags equal verify's flags
    R12h  before cut <= after cut; the DLQ version is unchanged; every silver, late and
          resolutions commit between the cuts carries userMetadata "replay:<id>"
    R12i  all cuts (Phase 3 control rows and completed replays) are totally ordered

Phase 5 (D5.4): a replay also heals `off:` entries whose schema number was unknown. Their event id
and time come from verify's own decoder (DlqRow, Entry). R12c wants the id that the bytes say; the
copies it resolves as `duplicate`, and the damaged entries it settles as `valid_copy`, have exactly
one row where they say, and count in R12b's balance per reason.

Scope (slice 3 part 2, option b). R12a, c, d, e, f and i are cheap and always run
lake-wide, over every replay (R12d reads each resolved entry's DLQ row as it is now: the
DLQ is append-only). R12b, g and h re-read each replay's cuts by time travel, so verify
runs them only for the replays in scope (`scope_replays`):
    all        every completed replay (verify --all-replays; the Spark tests)
    replay-id  one replay (verify --replay-id X)
    default    the replays newer than the last verified cut: the replay named in the state
               file (common/r12_state.py), whose b, g, h passed in an earlier verify. No
               file, or a file naming a replay or cut that is not in the lake: all.
A default or all run that passes proposes its newest completed replay as the next state
(`state_candidate`); the host writes it, verify never writes (it is read-only).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

MAX_EXAMPLES = 20
PARTS = ("R12a", "R12b", "R12c", "R12d", "R12e", "R12f", "R12g", "R12h", "R12i")
CUT_KEYS = ("silver", "late", "dlq", "resolutions")


@dataclass
class Part:
    violations: int = 0
    examples: list[str] = field(default_factory=list)

    def add(self, text: str) -> None:
        self.violations += 1
        if len(self.examples) < MAX_EXAMPLES:
            self.examples.append(text)


def _parts() -> dict[str, Part]:
    return {p: Part() for p in PARTS}


def audit_rows(rows: Iterable[Mapping[str, Any]], parts: dict[str, Part]
               ) -> dict[str, dict[str, Mapping[str, Any]]]:
    """R12a. Returns {replay_id: {phase: row}} for well-formed ids."""
    by: dict[str, dict[str, list[Mapping[str, Any]]]] = {}
    for r in rows:
        by.setdefault(r["replay_id"], {}).setdefault(r["phase"], []).append(r)
    out: dict[str, dict[str, Mapping[str, Any]]] = {}
    for rid, phases in sorted(by.items()):
        bad = [f"{p} x{len(v)}" for p, v in phases.items()
               if len(v) != 1 or p not in ("started", "completed")]
        if bad:
            parts["R12a"].add(f"{rid}: phases {bad}")
            continue
        if "started" not in phases:
            parts["R12a"].add(f"{rid}: completed without started")
            continue
        if "completed" not in phases:
            parts["R12a"].add(f"{rid}: started without completed: replay incomplete, re-run "
                              "the same id")
        out[rid] = {p: v[0] for p, v in phases.items()}
    return out


def cut_of(row: Mapping[str, Any]) -> tuple[int | None, ...]:
    return tuple(row.get(f"{k}_version") for k in CUT_KEYS)


def cuts_ordered(cuts: Sequence[tuple[str, tuple[int, ...]]], part: Part) -> None:
    """R12i: componentwise <= must be a total order. Sorted lexicographically, a total
    order shows as a chain whose every component never decreases."""
    chain = sorted(cuts, key=lambda c: c[1])
    for (na, a), (nb, b) in zip(chain, chain[1:], strict=False):
        if any(x > y for x, y in zip(a, b, strict=True)):
            da, db = dict(zip(CUT_KEYS, a, strict=True)), dict(zip(CUT_KEYS, b, strict=True))
            part.add(f"cuts not ordered: a second writer? {na} {da} vs {nb} {db}")


@dataclass(frozen=True)
class Accepted:
    """A row of S or L that a replay wrote or that has a resolution."""

    event_id: str
    table: str                  # silver | late
    origin: str | None
    replay_id: str | None
    silver_query_id: str | None
    silver_batch_id: int | None
    watermark_used_us: int | None   # late rows only
    quality_flags: tuple[str, ...] | None


@dataclass(frozen=True)
class Entry:
    """A DLQ entry, with verify's own decision under the replay's target version."""

    dlq_key: str
    event_id: str | None
    silver_query_id: str | None
    silver_batch_id: int | None
    event_time_us: int | None
    watermark_used_us: int | None
    accepted_by_verify: bool
    verify_flags: tuple[str, ...]


@dataclass(frozen=True)
class DlqRow:
    """A resolved entry's DLQ row as it is now (R12d, lake-wide; the DLQ is append-only)."""

    dlq_key: str
    silver_query_id: str | None
    silver_batch_id: int | None
    event_time_us: int | None
    watermark_used_us: int | None
    event_id: str | None = None         # for an `off:` entry: what its bytes say
    reason: str | None = None


MODES = ("default", "all", "replay-id")


def scope_replays(completed: Sequence[tuple[str, tuple[int, ...]]], mode: str,
                  replay_id: str | None = None, state: Mapping[str, Any] | None = None
                  ) -> dict[str, Any]:
    """Which completed replays get R12b, g, h. `completed`: (replay_id, after cut).

    Returns {"mode", "in_scope": [ids], "skipped": [ids], "note": str | None,
    "error": str | None}; an error makes R12 not checkable (an unknown --replay-id)."""
    ids = [rid for rid, _ in completed]
    out: dict[str, Any] = {"mode": mode, "in_scope": ids, "skipped": [], "note": None,
                           "error": None}
    if mode == "all":
        return out
    if mode == "replay-id":
        if replay_id not in ids:
            out.update(in_scope=[], error=f"--replay-id {replay_id}: no completed replay "
                       "with that id")
        else:
            out.update(in_scope=[replay_id], skipped=[i for i in ids if i != replay_id])
        return out
    if mode != "default":
        raise ValueError(f"unknown R12 scope mode {mode!r}")
    if state is None:
        out["note"] = "no state file: every replay"
        return out
    cut = tuple(state.get("cut", {}).get(k) for k in CUT_KEYS)
    known = dict(completed)
    if known.get(state.get("replay_id")) != cut:
        out["note"] = (f"state names replay {state.get('replay_id')} with cut {list(cut)}, "
                       "not a completed replay of this lake: every replay")
        return out
    newer = [rid for rid, c in completed if any(a > b for a, b in zip(c, cut, strict=True))]
    out.update(in_scope=newer, skipped=[i for i in ids if i not in newer],
               note=f"replays newer than {state['replay_id']} (verified "
                    f"{state.get('recorded_at')})")
    return out


@dataclass(frozen=True)
class ReplayInputs:
    """What verify read for one completed replay."""

    replay_id: str
    started: Mapping[str, Any]
    completed: Mapping[str, Any]
    selected: Sequence[Entry]                # the selection at the before cut
    s_before: int
    s_after: int
    l_before: int
    l_after: int
    d_open_before: Mapping[str, int]         # reason -> count at the before cut
    d_open_after: Mapping[str, int]
    commit_meta: Mapping[str, Sequence[tuple[int, str | None]]]   # table -> (version, meta)
    selected_reason: Mapping[str, str]       # dlq_key -> reason_code (selected entries)


def r12(audit: Iterable[Mapping[str, Any]], resolutions: Sequence[Mapping[str, Any]],
        accepted: Sequence[Accepted], control_wm: Mapping[tuple[str, int], int | None],
        replays: Sequence[ReplayInputs], control_cuts: Sequence[tuple[str, tuple[int, ...]]],
        dlq_rows: Mapping[str, DlqRow] | None = None, scope: Mapping[str, Any] | None = None,
        unreadable: Sequence[Mapping[str, str]] = ()) -> dict[str, Any]:
    """The R12 findings: {"checkable": True, "replays": n, part: {violations, examples}}.

    `replays`: the heavy inputs of the replays in scope (R12b, g, h run for these only).
    `dlq_rows`: dlq_key -> its DLQ row now, for every replay resolution (R12d, lake-wide);
    None builds it from the replays' selections (every replay in scope).
    `scope`: scope_replays' result, reported; None means every replay ("all").
    `unreadable`: replays in scope whose cuts did not read ({replay_id, error}); their
    R12b, g, h are not checkable (slice 6, D3.11). They never become the state candidate."""
    parts = _parts()
    ids = audit_rows(audit, parts)
    if dlq_rows is None:
        dlq_rows = {e.dlq_key: DlqRow(e.dlq_key, e.silver_query_id, e.silver_batch_id,
                                      e.event_time_us, e.watermark_used_us)
                    for x in replays for e in x.selected}
    # R12f
    seen: dict[str, int] = {}
    for r in resolutions:
        seen[r["dlq_key"]] = seen.get(r["dlq_key"], 0) + 1
    for k, n in sorted(seen.items()):
        if n > 1:
            parts["R12f"].add(f"{k}: {n} resolutions")
    replay_res = [r for r in resolutions if r.get("resolved_by") == "replay"]
    by_eid: dict[str, list[Accepted]] = {}
    for a in accepted:
        by_eid.setdefault(a.event_id, []).append(a)
    # R12c
    res_by_eid: dict[str, Mapping[str, Any]] = {}
    for r in replay_res:
        res_by_eid[r["event_id"]] = r
        rows = by_eid.get(r["event_id"], [])
        entry = dlq_rows.get(r["dlq_key"])
        says = entry.event_id if entry and r["dlq_key"].startswith("off:") else None
        if r["dlq_key"] != f"id:{r['event_id']}" and says != r["event_id"]:
            parts["R12c"].add(f"{r['dlq_key']}: resolution for event {r['event_id']}")
        if r["replay_id"] not in ids:
            parts["R12c"].add(f"{r['dlq_key']}: replay {r['replay_id']} has no audit rows")
        if len(rows) != 1:
            parts["R12c"].add(f"{r['dlq_key']}: in {len(rows)} rows of S ∪ L "
                              f"({[a.table for a in rows]})")
            continue
        a = rows[0]
        if a.table != r["resolved_to"]:
            parts["R12c"].add(f"{r['dlq_key']}: resolved_to {r['resolved_to']}, row in "
                              f"{a.table}")
        if (a.origin, a.replay_id) != ("replay", r["replay_id"]):
            parts["R12c"].add(f"{r['dlq_key']}: row origin {a.origin} replay_id "
                              f"{a.replay_id}, resolution by {r['replay_id']}")
    others = [r for r in resolutions
              if r.get("replay_id") is not None and r.get("resolved_by") != "replay"]
    for r in others:
        rows = by_eid.get(r["event_id"], [])
        if r["resolved_by"] not in ("duplicate", "valid_copy") or r["replay_id"] not in ids \
                or [a.table for a in rows] != [r["resolved_to"]]:
            parts["R12c"].add(f"{r['dlq_key']}: {r['resolved_by']} by {r['replay_id']} to "
                              f"{r['resolved_to']}, rows in {[a.table for a in rows]}")
    # R12e
    for a in accepted:
        if a.origin is None:
            if a.replay_id is not None:
                parts["R12e"].add(f"{a.event_id}: replay_id {a.replay_id} without origin")
            continue
        if a.origin != "replay":
            parts["R12e"].add(f"{a.event_id}: unknown origin {a.origin!r}")
            continue
        r = res_by_eid.get(a.event_id)
        if r is None or r["replay_id"] != a.replay_id:
            parts["R12e"].add(f"{a.event_id} ({a.table}): origin replay {a.replay_id}, "
                              f"resolution {None if r is None else r['replay_id']}")
    # R12d, lake-wide: every replay resolution's row against its DLQ entry
    d = parts["R12d"]
    for r in replay_res:
        rid = r["replay_id"]
        e = dlq_rows.get(r["dlq_key"])
        rows = by_eid.get(r["event_id"], [])
        if e is None:
            d.add(f"{rid}: {r['dlq_key']} resolved, no DLQ row")
            continue
        if len(rows) != 1:
            continue                                  # R12c already says so
        a = rows[0]
        late = (e.watermark_used_us is not None and e.event_time_us is not None
                and e.event_time_us <= e.watermark_used_us)
        want_table = "late" if late else "silver"
        if a.table != want_table:
            d.add(f"{rid}: {e.dlq_key} in {a.table}, its batch watermark says {want_table}")
        key = (e.silver_query_id, e.silver_batch_id)
        if key not in control_wm:
            d.add(f"{rid}: {e.dlq_key} batch {key} has no control row")
        elif control_wm[key] != e.watermark_used_us:
            d.add(f"{rid}: {e.dlq_key} watermark_used {e.watermark_used_us} != control wm "
                  f"{control_wm[key]} of batch {key}")
        if (a.silver_query_id, a.silver_batch_id) != key:
            d.add(f"{rid}: {e.dlq_key} row batch {(a.silver_query_id, a.silver_batch_id)} "
                  f"!= entry batch {key}")
        if a.table == "late" and a.watermark_used_us != e.watermark_used_us:
            d.add(f"{rid}: {e.dlq_key} late row wm {a.watermark_used_us} != entry wm "
                  f"{e.watermark_used_us}")
    # R12i, lake-wide: control cuts and every completed replay's cut (from its audit row)
    cuts = list(control_cuts)
    for rid, ph in sorted(ids.items()):
        co = ph.get("completed")
        if co is not None and None not in cut_of(co):
            cuts.append((f"replay {rid}", tuple(int(v) for v in cut_of(co))))
    # per replay in scope: R12b, R12g, R12h
    for x in replays:
        rid, st, co = x.replay_id, x.started, x.completed
        mine = [r for r in replay_res if r["replay_id"] == rid]
        also = [r for r in others if r["replay_id"] == rid]
        copies = [r for r in also if r["resolved_by"] == "duplicate"]
        n_s = sum(1 for r in mine if r["resolved_to"] == "silver")
        n_l = sum(1 for r in mine if r["resolved_to"] == "late")
        b = parts["R12b"]
        cb, cc = st["counts"], co["counts"]
        for what, got, want in (
                ("|S| after - before (time travel)", x.s_after - x.s_before, n_s),
                ("|L| after - before (time travel)", x.l_after - x.l_before, n_l),
                ("recorded |S| before", cb.get("silver_rows"), x.s_before),
                ("recorded |S| after", cc.get("after:silver_rows"), x.s_after),
                ("recorded |L| before", cb.get("late_rows"), x.l_before),
                ("recorded |L| after", cc.get("after:late_rows"), x.l_after),
                ("recorded passed", cc.get("passed"), len(mine) + len(copies)),
                ("recorded to_silver", cc.get("to_silver"), n_s),
                ("recorded to_late", cc.get("to_late"), n_l),
                ("recorded selected", cc.get("selected"), len(x.selected))):
            if got != want:
                b.add(f"{rid}: {what} {got} != {want}")
        res_reason: dict[str, int] = {}
        for r in [*mine, *also]:
            row = dlq_rows.get(r["dlq_key"])
            reason = x.selected_reason.get(r["dlq_key"], row.reason if row else None)
            res_reason[str(reason)] = res_reason.get(str(reason), 0) + 1
        for reason in sorted(set(x.d_open_before) | set(x.d_open_after) | set(res_reason)):
            drop = x.d_open_before.get(reason, 0) - x.d_open_after.get(reason, 0)
            if drop != res_reason.get(reason, 0):
                b.add(f"{rid}: D_open {reason} fell by {drop}, resolutions "
                      f"{res_reason.get(reason, 0)}")
        # R12g
        sel = {e.dlq_key: e for e in x.selected}
        resolved_keys = {r["dlq_key"] for r in [*mine, *copies]}
        for e in x.selected:
            if e.accepted_by_verify and e.dlq_key not in resolved_keys:
                parts["R12g"].add(f"{rid}: {e.dlq_key} passes under the target version, "
                                  "left open (missed)")
            if not e.accepted_by_verify and e.dlq_key in resolved_keys:
                parts["R12g"].add(f"{rid}: {e.dlq_key} still fails under the target "
                                  "version, resolved")
        for r in mine:
            e = sel.get(r["dlq_key"])
            if e is None:
                parts["R12g"].add(f"{rid}: {r['dlq_key']} resolved but not in the selection "
                                  "at the before cut")
                continue
            rows = by_eid.get(r["event_id"], [])
            if len(rows) != 1:
                continue                                  # R12c already says so
            a = rows[0]
            if e.accepted_by_verify and a.quality_flags is not None \
                    and tuple(a.quality_flags) != tuple(e.verify_flags):
                parts["R12g"].add(f"{rid}: {e.dlq_key} flags {list(a.quality_flags)} != "
                                  f"verify {list(e.verify_flags)}")
        # R12h
        h = parts["R12h"]
        cs, cc_ = cut_of(st), cut_of(co)
        if None in cs or None in cc_:
            h.add(f"{rid}: incomplete cut {cs} / {cc_}")
        else:
            if any(a > b_ for a, b_ in zip(cs, cc_, strict=True)):
                h.add(f"{rid}: before cut {cs} > after cut {cc_}")
            if cs[2] != cc_[2]:
                h.add(f"{rid}: the DLQ changed during the replay ({cs[2]} -> {cc_[2]})")
        want = f"replay:{rid}"
        for table, metas in x.commit_meta.items():
            for v, meta in metas:
                if meta != want:
                    h.add(f"{rid}: {table} version {v} written by {meta!r}, not {want}")
    cuts_ordered(cuts, parts["R12i"])
    scope = dict(scope) if scope is not None else {
        "mode": "all", "in_scope": [x.replay_id for x in replays], "skipped": [],
        "note": None, "error": None}
    completed = sorted(((tuple(int(v) for v in cut_of(ph["completed"])), rid)
                        for rid, ph in ids.items() if "completed" in ph
                        and None not in cut_of(ph["completed"])))
    candidate = None
    if scope.get("mode") in ("default", "all") and completed and not unreadable:
        cut, rid = completed[-1]
        candidate = {"replay_id": rid, "cut": dict(zip(CUT_KEYS, cut, strict=True))}
    return {"checkable": True, "replays": len(completed), "replay_ids": sorted(ids),
            "heavy_checked": sorted(x.replay_id for x in replays), "scope": scope,
            "unreadable_cuts": [dict(u) for u in unreadable],
            "state_candidate": candidate,
            "resolutions_by_replay": len(replay_res),
            "resolved_ids_by_replay": {rid: sorted(r["event_id"] for r in replay_res
                                                   if r["replay_id"] == rid)
                                       for rid in sorted({r["replay_id"] for r in replay_res})},
            **{p: {"violations": parts[p].violations, "examples": parts[p].examples}
               for p in PARTS}}


def r12_verdict(r: Mapping[str, Any]) -> tuple[str, list[str]]:
    """FAIL if any part has problems; else "not checkable" if a replay's cut did not
    read; else PASS."""
    if not r.get("checkable"):
        return f"not checkable: {r.get('reason')}", [f"R12 not checkable: {r.get('reason')}"]
    notes = [f"{p}: {r[p]['violations']} problems: {r[p]['examples']}" for p in PARTS
             if int(r[p]["violations"]) > 0]
    bad = r.get("unreadable_cuts") or []
    if bad:
        ids = [b["replay_id"] for b in bad]
        notes.append(f"R12b, g, h not checkable for replays {ids}: their cuts do not read "
                     f"({bad[0]['error']})")
    if any(not n.startswith("R12b, g, h not checkable") for n in notes):
        return "FAIL", notes
    if bad:
        return f"not checkable: cuts of replays {[b['replay_id'] for b in bad]} do not read", \
            notes
    return "PASS", notes
