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
        replays: Sequence[ReplayInputs], control_cuts: Sequence[tuple[str, tuple[int, ...]]]
        ) -> dict[str, Any]:
    """The R12 findings: {"checkable": True, "replays": n, part: {violations, examples}}."""
    parts = _parts()
    ids = audit_rows(audit, parts)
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
        if r["dlq_key"] != f"id:{r['event_id']}":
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
    # per completed replay: R12b, R12d, R12g, R12h
    cuts = list(control_cuts)
    for x in replays:
        rid, st, co = x.replay_id, x.started, x.completed
        mine = [r for r in replay_res if r["replay_id"] == rid]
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
                ("recorded passed", cc.get("passed"), len(mine)),
                ("recorded to_silver", cc.get("to_silver"), n_s),
                ("recorded to_late", cc.get("to_late"), n_l),
                ("recorded selected", cc.get("selected"), len(x.selected))):
            if got != want:
                b.add(f"{rid}: {what} {got} != {want}")
        res_reason: dict[str, int] = {}
        for r in mine:
            reason = x.selected_reason.get(r["dlq_key"])
            res_reason[str(reason)] = res_reason.get(str(reason), 0) + 1
        for reason in sorted(set(x.d_open_before) | set(x.d_open_after) | set(res_reason)):
            drop = x.d_open_before.get(reason, 0) - x.d_open_after.get(reason, 0)
            if drop != res_reason.get(reason, 0):
                b.add(f"{rid}: D_open {reason} fell by {drop}, resolutions "
                      f"{res_reason.get(reason, 0)}")
        # R12d + R12g
        sel = {e.dlq_key: e for e in x.selected}
        resolved_keys = {r["dlq_key"] for r in mine}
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
            late = (e.watermark_used_us is not None and e.event_time_us is not None
                    and e.event_time_us <= e.watermark_used_us)
            want_table = "late" if late else "silver"
            d = parts["R12d"]
            if a.table != want_table:
                d.add(f"{rid}: {e.dlq_key} in {a.table}, its batch watermark says "
                      f"{want_table}")
            key = (e.silver_query_id, e.silver_batch_id)
            if key not in control_wm:
                d.add(f"{rid}: {e.dlq_key} batch {key} has no control row")
            elif control_wm[key] != e.watermark_used_us:
                d.add(f"{rid}: {e.dlq_key} watermark_used {e.watermark_used_us} != control "
                      f"wm {control_wm[key]} of batch {key}")
            if (a.silver_query_id, a.silver_batch_id) != key:
                d.add(f"{rid}: {e.dlq_key} row batch {(a.silver_query_id, a.silver_batch_id)}"
                      f" != entry batch {key}")
            if a.table == "late" and a.watermark_used_us != e.watermark_used_us:
                d.add(f"{rid}: {e.dlq_key} late row wm {a.watermark_used_us} != entry wm "
                      f"{e.watermark_used_us}")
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
            cuts.append((f"replay {rid}", tuple(int(v) for v in cc_)))
        want = f"replay:{rid}"
        for table, metas in x.commit_meta.items():
            for v, meta in metas:
                if meta != want:
                    h.add(f"{rid}: {table} version {v} written by {meta!r}, not {want}")
    cuts_ordered(cuts, parts["R12i"])
    return {"checkable": True, "replays": len(replays), "replay_ids": sorted(ids),
            "resolutions_by_replay": len(replay_res),
            "resolved_ids_by_replay": {rid: sorted(r["event_id"] for r in replay_res
                                                   if r["replay_id"] == rid)
                                       for rid in sorted({r["replay_id"] for r in replay_res})},
            **{p: {"violations": parts[p].violations, "examples": parts[p].examples}
               for p in PARTS}}


def r12_verdict(r: Mapping[str, Any]) -> tuple[str, list[str]]:
    if not r.get("checkable"):
        return f"not checkable: {r.get('reason')}", [f"R12 not checkable: {r.get('reason')}"]
    notes = [f"{p}: {r[p]['violations']} problems: {r[p]['examples']}" for p in PARTS
             if int(r[p]["violations"]) > 0]
    return ("FAIL" if notes else "PASS"), notes
