"""R13: gold, recomputed by verify on its own (Phase 3 slice 4, DECISIONS D3.9).

Standard library only, like oracle_gates.py (R11): plain Python loops over plain row
dicts, no Spark and no import of streaming/gold.py (an AST unit test enforces both). The
two implementations share only the specification (slice 4 plan section 2, D3.9) and the
hand-written corpus tests/gold_corpus.py, which both must reproduce exactly.

`compute(rows)`: S ∪ L at a cut (each row with a `source` of silver | late) ->
    match_results     one row per match_id; X1-X4; `complete` = none of X1, X3, X4
    champion_patch_stats  per (champion_id, the pick's own patch_version), from the picks
                      of complete matches; the unit is the (match_id, team) side:
                      games = distinct sides with the champion, wins = those that won,
                      games_with_flags = those whose match has a flagged row
    counts            what the gold run's `completed` row must record

`r13(...)`: the verdict parts for the newest completed gold run:
    R13a  every run id: exactly one `started` row, at most one `completed`; started
          without completed -> "gold run n incomplete: run make gold"
    R13b  the run's cut equals a recorded cut (a Phase 3 control row or a completed replay)
    R13c  match_results at the recorded version == compute() at the cut (row multisets)
    R13d  champion_patch_stats the same
    R13e  the completed row's counts == the tables' and compute()'s
    R13f  each recorded table version's commit holds txn (gold, run_id)
    R13g  no gold table version after the recorded one, except versions written with the
          txn of a run R13a flags (incomplete or malformed)
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

X_IDS = ("X1", "X2", "X3", "X4")
EXCLUDING = frozenset({"X1", "X3", "X4"})
TEAMS = ("blue", "red")
CUT_KEYS = ("silver", "late", "dlq", "resolutions")
TABLES = ("match_results", "champion_patch_stats")
APP_ID = "gold"
PARTS = ("R13a", "R13b", "R13c", "R13d", "R13e", "R13f", "R13g")
MAX_EXAMPLES = 20
MATCH_COLUMNS = ("match_id", "patch_version", "n_patches", "region", "start_time",
                 "end_time", "duration_s", "winning_team", "blue_picks", "red_picks",
                 "n_events", "n_late", "n_replayed", "n_flagged", "flags", "x_checks",
                 "complete")
STAT_COLUMNS = ("champion_id", "patch_version", "games", "wins", "win_rate",
                "games_with_flags")
COUNT_KEYS = ("matches_total", "matches_complete", "x_counts", "input_silver_rows",
              "input_late_rows", "rows_without_match", "picks_without_patch",
              "picks_without_champion", "match_results_rows", "champion_patch_stats_rows")


@dataclass
class Gold:
    matches: list[dict[str, Any]]
    stats: list[dict[str, Any]]
    counts: dict[str, Any]


def _single(values: Iterable[Any]) -> tuple[Any, int]:
    distinct = {v for v in values if v is not None}
    return (next(iter(distinct)) if len(distinct) == 1 else None), len(distinct)


def _x_checks(rows: Sequence[Mapping[str, Any]], blue: int, red: int) -> list[str]:
    types = Counter(r["event_type"] for r in rows)
    out = []
    if types["match_start"] == 0 or types["match_end"] == 0:
        out.append("X1")
    seqs = [r["match_seq"] for r in rows]
    known = [s for s in seqs if s is not None]
    if (len(known) != len(seqs) or len(set(known)) != len(known)
            or set(known) != set(range(1, max(known) + 1))):
        out.append("X2")
    if blue != red or blue == 0:
        out.append("X3")
    if types["match_end"] > 1:
        out.append("X4")
    return out


def _match_row(match_id: str, rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    patch, n_patches = _single(r["patch_version"] for r in rows)
    region, _ = _single(r["region"] for r in rows)
    starts = [r for r in rows if r["event_type"] == "match_start"]
    ends = [r for r in rows if r["event_type"] == "match_end"]
    picks = [r for r in rows if r["event_type"] == "champion_pick"]
    blue = sum(1 for p in picks if p["team"] == "blue")
    red = sum(1 for p in picks if p["team"] == "red")
    flags = sorted({f for r in rows for f in (r["quality_flags"] or [])})
    x = _x_checks(rows, blue, red)
    one_end = ends[0] if len(ends) == 1 else None
    return {
        "match_id": match_id, "patch_version": patch, "n_patches": n_patches,
        "region": region,
        "start_time": min((r["event_time"] for r in starts), default=None),
        "end_time": min((r["event_time"] for r in ends), default=None),
        "duration_s": one_end["duration_s"] if one_end else None,
        "winning_team": one_end["winning_team"] if one_end else None,
        "blue_picks": blue, "red_picks": red, "n_events": len(rows),
        "n_late": sum(1 for r in rows if r["source"] == "late"),
        "n_replayed": sum(1 for r in rows if r["origin"] == "replay"),
        "n_flagged": sum(1 for r in rows if r["quality_flags"]),
        "flags": flags, "x_checks": x, "complete": not (set(x) & EXCLUDING),
    }


def compute(rows: Iterable[Mapping[str, Any]]) -> Gold:
    """Both gold tables and the run counts from S ∪ L rows (module docstring)."""
    by_match: dict[str, list[Mapping[str, Any]]] = {}
    counts: dict[str, Any] = {"input_silver_rows": 0, "input_late_rows": 0,
                              "rows_without_match": 0, "picks_without_patch": 0,
                              "picks_without_champion": 0}
    for row in rows:
        counts["input_late_rows" if row["source"] == "late" else "input_silver_rows"] += 1
        if row["match_id"] is None:
            counts["rows_without_match"] += 1
            continue
        by_match.setdefault(row["match_id"], []).append(row)
    matches = [_match_row(m, rs) for m, rs in sorted(by_match.items())]

    sides: dict[tuple[str, str], dict[tuple[str, str], bool]] = {}   # stat key -> side -> won
    flagged_sides: dict[tuple[str, str], set[tuple[str, str]]] = {}
    for m in matches:
        if not m["complete"]:
            continue
        for p in by_match[m["match_id"]]:
            if p["event_type"] != "champion_pick" or p["team"] not in TEAMS:
                continue
            if p["champion_id"] is None:
                counts["picks_without_champion"] += 1
                continue
            if p["patch_version"] is None:
                counts["picks_without_patch"] += 1
                continue
            key = (p["champion_id"], p["patch_version"])
            side = (m["match_id"], p["team"])
            sides.setdefault(key, {})[side] = p["team"] == m["winning_team"]
            if m["n_flagged"] > 0:
                flagged_sides.setdefault(key, set()).add(side)
    stats = []
    for (champ, patch), won in sorted(sides.items()):
        games, wins = len(won), sum(1 for w in won.values() if w)
        stats.append({"champion_id": champ, "patch_version": patch, "games": games,
                      "wins": wins, "win_rate": wins / games,
                      "games_with_flags": len(flagged_sides.get((champ, patch), set()))})
    x_counts = {x: sum(1 for m in matches if x in m["x_checks"]) for x in X_IDS}
    counts.update(matches_total=len(matches),
                  matches_complete=sum(1 for m in matches if m["complete"]),
                  x_counts=x_counts, match_results_rows=len(matches),
                  champion_patch_stats_rows=len(stats))
    return Gold(matches, stats, counts)


# --- comparing tables ----------------------------------------------------------------------

def _frozen(v: Any) -> Any:
    if isinstance(v, list | tuple):
        return tuple(_frozen(x) for x in v)
    if isinstance(v, dict):
        return tuple(sorted((k, _frozen(x)) for k, x in v.items()))
    return v


def row_key(row: Mapping[str, Any], columns: Sequence[str]) -> tuple[Any, ...]:
    return tuple(_frozen(row.get(c)) for c in columns)


def table_diff(actual: Iterable[Mapping[str, Any]], expected: Iterable[Mapping[str, Any]],
               columns: Sequence[str]) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]:
    """(rows only in actual, rows only in expected), as multisets of column tuples."""
    a = Counter(row_key(r, columns) for r in actual)
    e = Counter(row_key(r, columns) for r in expected)
    return sorted((a - e).elements(), key=repr), sorted((e - a).elements(), key=repr)


# --- the verdict ---------------------------------------------------------------------------

@dataclass
class Part:
    violations: int = 0
    examples: list[str] = field(default_factory=list)

    def add(self, text: str) -> None:
        self.violations += 1
        if len(self.examples) < MAX_EXAMPLES:
            self.examples.append(text)


def cut_of(row: Mapping[str, Any]) -> tuple[Any, ...]:
    return tuple(row.get(f"{k}_version") for k in CUT_KEYS)


def audit_runs(rows: Iterable[Mapping[str, Any]], part: Part
               ) -> tuple[dict[int, dict[str, Mapping[str, Any]]], set[int]]:
    """R13a. ({run_id: {phase: row}} for well-formed ids, flagged run ids): flagged =
    incomplete or malformed runs, whose gold table versions R13g leaves to R13a."""
    by: dict[int, dict[str, list[Mapping[str, Any]]]] = {}
    for r in rows:
        by.setdefault(int(r["run_id"]), {}).setdefault(r["phase"], []).append(r)
    out: dict[int, dict[str, Mapping[str, Any]]] = {}
    incomplete: set[int] = set()
    for rid, phases in sorted(by.items()):
        bad = [f"{p} x{len(v)}" for p, v in sorted(phases.items())
               if len(v) != 1 or p not in ("started", "completed")]
        if bad:
            part.add(f"run {rid}: phases {bad}")
            incomplete.add(rid)
            continue
        if "started" not in phases:
            part.add(f"run {rid}: completed without started")
            continue
        if "completed" not in phases:
            part.add(f"gold run {rid} incomplete: run make gold")
            incomplete.add(rid)
        elif cut_of(phases["started"][0]) != cut_of(phases["completed"][0]):
            part.add(f"run {rid}: started cut {cut_of(phases['started'][0])} != completed "
                     f"cut {cut_of(phases['completed'][0])}")
        out[rid] = {p: v[0] for p, v in phases.items()}
    return out, incomplete


def table_counts(matches: Sequence[Mapping[str, Any]], stats: Sequence[Mapping[str, Any]]
                 ) -> dict[str, Any]:
    """The table-side counts R13e compares with the completed row."""
    return {"match_results_rows": len(matches), "champion_patch_stats_rows": len(stats),
            "matches_total": len(matches),
            "matches_complete": sum(1 for m in matches if m.get("complete")),
            "x_counts": {x: sum(1 for m in matches if x in (m.get("x_checks") or []))
                         for x in X_IDS}}


@dataclass(frozen=True)
class GoldInputs:
    """What verify read for R13 (all plain data)."""

    runs: Sequence[Mapping[str, Any]]                      # every gold/_runs row
    recorded_cuts: Sequence[tuple[str, tuple[int, ...]]]   # control rows + completed replays
    matches: Sequence[Mapping[str, Any]] | None            # at the recorded version
    stats: Sequence[Mapping[str, Any]] | None
    expected: Gold | None                                  # compute() at the run's cut
    txns: Mapping[str, Mapping[int, Sequence[tuple[str, int]]]]   # table -> version -> txns
    latest: Mapping[str, int | None]                       # table -> newest version


def newest_completed(runs: Mapping[int, Mapping[str, Mapping[str, Any]]]) -> int | None:
    done = [rid for rid, ph in runs.items() if "completed" in ph]
    return max(done) if done else None


def r13(x: GoldInputs) -> dict[str, Any]:
    """The R13 report for the newest completed run (module docstring)."""
    parts = {p: Part() for p in PARTS}
    runs, incomplete = audit_runs(x.runs, parts["R13a"])
    rid = newest_completed(runs)
    if rid is None:
        return {"checkable": False, "reason": "no completed gold run",
                "runs": len(runs), "flagged_runs": sorted(incomplete)}
    done = runs[rid]["completed"]
    cut = tuple(int(v) for v in cut_of(done)) if None not in cut_of(done) else None
    if cut is None or cut not in {c for _, c in x.recorded_cuts}:
        parts["R13b"].add(f"run {rid}: gold read an unrecorded cut "
                          f"{dict(zip(CUT_KEYS, cut_of(done), strict=True))}")
    if x.matches is None or x.stats is None or x.expected is None:
        return {"checkable": False, "reason": f"run {rid}: a recorded version is not "
                "readable", "run_id": rid}
    for name, actual, exp, cols, part in (
            ("match_results", x.matches, x.expected.matches, MATCH_COLUMNS, "R13c"),
            ("champion_patch_stats", x.stats, x.expected.stats, STAT_COLUMNS, "R13d")):
        extra, missing = table_diff(actual, exp, cols)
        for row in extra:
            parts[part].add(f"{name}: row not in the recompute: {row}")
        for row in missing:
            parts[part].add(f"{name}: recompute row missing in gold: {row}")
    dup = [k for k, n in Counter(m.get("match_id") for m in x.matches).items() if n > 1]
    for k in dup:
        parts["R13c"].add(f"match_results: match_id {k} twice")
    have = {**table_counts(x.matches, x.stats),
            **{k: x.expected.counts[k] for k in COUNT_KEYS
               if k not in ("match_results_rows", "champion_patch_stats_rows",
                            "matches_total", "matches_complete", "x_counts")}}
    for k in COUNT_KEYS:
        recorded = done.get(k)
        if isinstance(recorded, Mapping):
            recorded = {a: int(b) for a, b in recorded.items()}
        if recorded != have[k]:
            parts["R13e"].add(f"run {rid}: completed {k} = {recorded}, tables/recompute "
                              f"{have[k]}")
    for t in TABLES:
        v = done.get(f"{t}_version")
        if v is None or (APP_ID, rid) not in [tuple(a) for a in x.txns.get(t, {}).get(
                int(v), [])]:
            parts["R13f"].add(f"{t} version {v}: its commit holds no txn ({APP_ID}, {rid})")
        latest = x.latest.get(t)
        if v is not None and latest is not None:
            for later in range(int(v) + 1, latest + 1):
                tx = [tuple(a) for a in x.txns.get(t, {}).get(later, [])]
                if not any(app == APP_ID and int(n) in incomplete for app, n in tx):
                    parts["R13g"].add(f"{t} version {later} written after run {rid} "
                                      f"(txns {tx}); no run flagged by R13a explains it")
    return {"checkable": True, "run_id": rid, "cut": dict(zip(CUT_KEYS, cut_of(done),
                                                              strict=True)),
            "cut_source": done.get("cut_source"), "runs": len(runs),
            "flagged_runs": sorted(incomplete), "counts": x.expected.counts,
            **{p: {"violations": parts[p].violations, "examples": parts[p].examples}
               for p in PARTS}}


def r13_verdict(r: Mapping[str, Any]) -> tuple[str, list[str]]:
    if not r.get("checkable"):
        return f"not checkable: {r.get('reason')}", [f"R13 not checkable: {r.get('reason')}"]
    notes = [f"{p}: {r[p]['violations']} problems: {r[p]['examples']}" for p in PARTS
             if int(r[p]["violations"]) > 0]
    return ("FAIL" if notes else "PASS"), notes


def failing_parts(r: Mapping[str, Any]) -> set[str]:
    """{'a', 'c', ...}: the R13 parts with violations (tests compare exact sets)."""
    return {p[-1] for p in PARTS if r.get(p) and int(r[p]["violations"]) > 0}
