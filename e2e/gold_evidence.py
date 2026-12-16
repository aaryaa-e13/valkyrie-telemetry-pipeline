"""smoke-gold's evidence rule (slice 4 plan 6.2 step 6, as amended by D3.9). Pure.

Before the replay (G1) the run's SEA match has no row in S ∪ L: every one of its events
is in the DLQ (`corrupt.choose` gives every event of that match `new_region` and
nothing else). After the replay (G2) all of them are in S ∪ L. So, exactly:

    match_results   G2 has one more row, the SEA match, and it is complete; every other
                    row is identical (the job was stopped; only the replay wrote);
    complete set    G2 - G1 == {SEA match}; nothing became incomplete
    champion stats  the unit is the (match_id, team) side (D3.9). The SEA match adds one
                    side per distinct (champion, patch, team): for each such side its
                    (champion, patch) row gets games + 1, wins + 1 iff the side won,
                    games_with_flags + 1 iff the match has a flagged row. Every other
                    row is identical.

`sides`: the SEA match's distinct (champion_id, patch_version, team) picks, read from
silver/late by the caller (the smoke: pyarrow over the live files; the Spark test: Spark).
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

StatKey = tuple[str, str]


def _by(rows: Iterable[Mapping[str, Any]], key: Any) -> dict[Any, dict[str, Any]]:
    out: dict[Any, dict[str, Any]] = {}
    for r in rows:
        k = key(r)
        if k in out:
            raise ValueError(f"key {k} twice")
        out[k] = dict(r)
    return out


def _norm(v: Any) -> Any:
    return tuple(v) if isinstance(v, list | tuple) else v


def _same(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    return {k: _norm(v) for k, v in a.items()} == {k: _norm(v) for k, v in b.items()}


def expected_stat_delta(sides: Iterable[tuple[str, str | None, str]], winner: str | None,
                        flagged: bool) -> dict[StatKey, tuple[int, int, int]]:
    """(champion, patch) -> (games, wins, games_with_flags) added by one complete match."""
    out: Counter[tuple[StatKey, str]] = Counter()
    for champ, patch, team in set(sides):
        if champ is None or patch is None or team not in ("blue", "red"):
            continue
        out[((champ, patch), "games")] += 1
        out[((champ, patch), "wins")] += int(team == winner)
        out[((champ, patch), "flags")] += int(flagged)
    keys = {k for k, _ in out}
    return {k: (out[(k, "games")], out[(k, "wins")], out[(k, "flags")]) for k in keys}


def judge_gold_delta(before_matches: Sequence[Mapping[str, Any]],
                     after_matches: Sequence[Mapping[str, Any]],
                     before_stats: Sequence[Mapping[str, Any]],
                     after_stats: Sequence[Mapping[str, Any]], sea_match: str,
                     sides: Iterable[tuple[str, str | None, str]]
                     ) -> tuple[list[str], dict[str, Any]]:
    """(problems, evidence) for the G1 -> G2 change (module docstring)."""
    problems: list[str] = []
    bm = _by(before_matches, lambda r: r["match_id"])
    am = _by(after_matches, lambda r: r["match_id"])
    sea = am.get(sea_match)
    ev: dict[str, Any] = {"matches_before": len(bm), "matches_after": len(am),
                          "sea_match": sea_match}
    if sea_match in bm:
        problems.append(f"SEA match {sea_match} already had a gold row before the replay")
    if sea is None:
        problems.append(f"SEA match {sea_match} has no gold row after the replay")
        return problems, ev
    if not sea.get("complete"):
        problems.append(f"SEA match not complete after the replay: {sea.get('x_checks')}")
    if set(am) - set(bm) != {sea_match} or set(bm) - set(am):
        problems.append(f"matches added {sorted(set(am) - set(bm))[:10]}, removed "
                        f"{sorted(set(bm) - set(am))[:10]}; expected only {sea_match}")
    changed = sorted(k for k in set(am) & set(bm) if not _same(am[k], bm[k]))
    if changed:
        problems.append(f"other match rows changed: {changed[:10]}")
    cb = {k for k, r in bm.items() if r.get("complete")}
    ca = {k for k, r in am.items() if r.get("complete")}
    ev.update(complete_before=len(cb), complete_after=len(ca),
              complete_added=sorted(ca - cb), complete_lost=sorted(cb - ca))
    if ca - cb != {sea_match} or cb - ca:
        problems.append(f"complete matches added {sorted(ca - cb)[:10]}, lost "
                        f"{sorted(cb - ca)[:10]}; expected added == {{{sea_match}}}")

    want = expected_stat_delta(sides, sea.get("winning_team"),
                               int(sea.get("n_flagged") or 0) > 0)
    bs = _by(before_stats, lambda r: (r["champion_id"], r["patch_version"]))
    as_ = _by(after_stats, lambda r: (r["champion_id"], r["patch_version"]))
    got: dict[StatKey, tuple[int, int, int]] = {}
    for k in set(bs) | set(as_):
        b = bs.get(k, {"games": 0, "wins": 0, "games_with_flags": 0})
        a = as_.get(k, {"games": 0, "wins": 0, "games_with_flags": 0})
        d = (int(a["games"]) - int(b["games"]), int(a["wins"]) - int(b["wins"]),
             int(a["games_with_flags"]) - int(b["games_with_flags"]))
        if d != (0, 0, 0):
            got[k] = d
        elif k in bs and k in as_ and not _same(bs[k], as_[k]):
            problems.append(f"stat row {k} changed without a games change")
    ev.update(stat_rows_changed=len(got), sides=len(set(sides)),
              wins_added=sum(w for _, w, _ in got.values()))
    if got != want:
        problems.append(f"champion stats delta {sorted(got.items())[:10]} != expected "
                        f"{sorted(want.items())[:10]}")
    return problems, ev
