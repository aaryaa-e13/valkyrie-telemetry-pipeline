"""Phase 3 slice 4: verify's own gold recompute (streaming/oracle_gold.py) and R13's parts.

The corpus test is half of the two-implementation check (D3.9): the other half,
tests/spark/test_gold.py, runs gold's Spark job on the same corpus against the same
hand-written expected tables (tests/gold_corpus.py).
"""

from __future__ import annotations

import ast
import sys
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from streaming import oracle_gold as og
from tests import gold_corpus as gc


def _imports(path: str) -> set[str]:
    tree = ast.parse(Path(path).read_text())
    mods = {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
    mods |= {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) and n.module}
    for n in ast.walk(tree):      # `from streaming import gold` names the module as an alias
        if isinstance(n, ast.ImportFrom) and n.module:
            mods |= {f"{n.module}.{a.name}" for a in n.names}
    return mods


# --- the corpus ---------------------------------------------------------------------------

def test_the_corpus_gives_the_hand_written_match_results() -> None:
    got = og.compute(gc.ROWS)
    assert got.matches == gc.EXPECTED_MATCHES


def test_the_corpus_gives_the_hand_written_champion_patch_stats() -> None:
    got = og.compute(gc.ROWS)
    assert got.stats == gc.EXPECTED_STATS


def test_the_corpus_gives_the_hand_written_run_counts() -> None:
    assert og.compute(gc.ROWS).counts == gc.EXPECTED_COUNTS


def test_the_corpus_columns_are_the_oracles() -> None:
    assert (gc.MATCH_COLUMNS, gc.STAT_COLUMNS) == (og.MATCH_COLUMNS, og.STAT_COLUMNS)


def test_row_order_does_not_matter() -> None:
    a = og.compute(gc.ROWS)
    b = og.compute(list(reversed(gc.ROWS)))
    assert (a.matches, a.stats, a.counts) == (b.matches, b.stats, b.counts)


# --- the champion unit (approved change 1) ------------------------------------------------

def _match(n: int, picks: list[tuple[str, str, str | None]], winner: str) -> list[dict[str, Any]]:
    rows = [gc.start(n)]
    for i, (team, champ, patch) in enumerate(picks, start=2):
        rows.append(gc.pick(n, i, team, champ, patch=patch))
    rows.append(gc.end(n, len(picks) + 2, winner, 600))
    return rows


def _stat(rows: list[dict[str, Any]], champ: str, patch: str = "14.3") -> tuple[int, int]:
    s = [x for x in og.compute(rows).stats if (x["champion_id"], x["patch_version"])
         == (champ, patch)]
    return (s[0]["games"], s[0]["wins"]) if s else (0, 0)


def test_a_mirror_pick_is_two_games_and_one_win_not_100_percent() -> None:
    rows = _match(1, [("blue", "ch_x", "14.3"), ("red", "ch_x", "14.3")], "blue")
    assert _stat(rows, "ch_x") == (2, 1)


def test_the_same_champion_twice_on_one_side_is_one_game() -> None:
    rows = _match(1, [("blue", "ch_x", "14.3"), ("blue", "ch_x", "14.3"),
                      ("red", "ch_y", "14.3"), ("red", "ch_z", "14.3")], "blue")
    assert _stat(rows, "ch_x") == (1, 1)


def test_a_pick_with_a_null_patch_is_left_out_and_counted() -> None:
    rows = _match(1, [("blue", "ch_x", None), ("red", "ch_y", "14.3")], "blue")
    got = og.compute(rows)
    assert [s["champion_id"] for s in got.stats] == ["ch_y"]
    assert got.counts["picks_without_patch"] == 1
    assert got.matches[0]["patch_version"] == "14.3"


# --- X-check edges ------------------------------------------------------------------------

def test_x2_also_fails_on_a_null_match_seq() -> None:
    rows = _match(1, [("blue", "ch_x", "14.3"), ("red", "ch_y", "14.3")], "red")
    rows.append(gc.kill(1, 9, match_seq=None))
    assert og.compute(rows).matches[0]["x_checks"] == ["X2"]


def test_x3_fails_with_no_picks_and_x1_without_a_start() -> None:
    rows = [gc.end(1, 1, "blue", 600)]
    m = og.compute(rows).matches[0]
    assert (m["x_checks"], m["complete"]) == (["X1", "X3"], False)


def test_a_late_flagged_replayed_row_counts_everywhere() -> None:
    rows = _match(1, [("blue", "ch_x", "14.3"), ("red", "ch_y", "14.3")], "blue")
    rows[1].update(source="late", origin="replay", quality_flags=["player_id_sentinel"])
    m = og.compute(rows).matches[0]
    assert (m["n_late"], m["n_replayed"], m["n_flagged"], m["complete"]) == (1, 1, 1, True)
    assert og.compute(rows).stats[0]["games_with_flags"] == 1


# --- independence (like R11) -------------------------------------------------------------

def test_the_oracle_imports_nothing_but_the_standard_library() -> None:
    mods = {m.split(".")[0] for m in _imports("streaming/oracle_gold.py")}
    assert mods <= set(sys.stdlib_module_names) | {"__future__"}, mods


def test_gold_and_its_oracle_do_not_import_each_other_and_verify_not_gold() -> None:
    assert not any(m.endswith("oracle_gold") for m in _imports("streaming/gold.py"))
    assert not any(m in ("streaming.gold", "gold") or m.endswith(".gold")
                   for m in _imports("streaming/oracle_gold.py"))
    assert "streaming.gold" not in _imports("streaming/verify_manifest.py")


# --- R13 on plain inputs -------------------------------------------------------------------

CUT = (10, 4, 6, 2)
RECORDED = [("control q/5", CUT)]


def _runs(rid: int = 1, cut: tuple[int, ...] = CUT, **done: Any) -> list[dict[str, Any]]:
    exp = og.compute(gc.ROWS)
    c = dict(zip(og.CUT_KEYS, cut, strict=True))
    started = {"run_id": rid, "phase": "started", **{f"{k}_version": v for k, v in c.items()}}
    completed = {**started, "phase": "completed", "match_results_version": 0,
                 "champion_patch_stats_version": 0, **exp.counts, **done}
    return [started, completed]


def _inputs(runs: list[dict[str, Any]], **kw: Any) -> og.GoldInputs:
    exp = og.compute(gc.ROWS)
    base: dict[str, Any] = dict(
        runs=runs, recorded_cuts=RECORDED, matches=exp.matches, stats=exp.stats,
        expected=exp, txns={t: {0: [("gold", 1)]} for t in og.TABLES},
        latest={t: 0 for t in og.TABLES})
    base.update(kw)
    return og.GoldInputs(**base)


def test_r13_passes_on_a_clean_run() -> None:
    r = og.r13(_inputs(_runs()))
    assert og.r13_verdict(r) == ("PASS", []) and og.failing_parts(r) == set()


@pytest.mark.parametrize(("change", "parts"), [
    ("drop_completed", {"a"}),
    ("unrecorded_cut", {"b"}),
    ("flip_winner", {"c"}),
    ("drop_stat", {"d", "e"}),
    ("edit_x_counts", {"e"}),
    ("no_txn", {"f"}),
    ("later_version", {"g"}),
])
def test_r13_parts_on_plain_tampers(change: str, parts: set[str]) -> None:
    exp = og.compute(gc.ROWS)
    runs = _runs()
    kw: dict[str, Any] = {}
    if change == "drop_completed":
        runs = [_runs()[0], *(_runs(2)[:1])]          # run 1 started only, run 2 started only
        r = og.r13(_inputs(runs))
        assert not r["checkable"] and r["reason"] == "no completed gold run"
        runs = [*_runs(), _runs(2)[0]]                 # run 2 incomplete -> a
        kw["txns"] = {t: {0: [("gold", 1)], 1: [("gold", 2)]} for t in og.TABLES}
        kw["latest"] = {t: 1 for t in og.TABLES}
    elif change == "unrecorded_cut":
        runs = _runs(cut=(10, 4, 7, 2))
    elif change == "flip_winner":
        m = [dict(x) for x in exp.matches]
        m[0]["winning_team"] = "red"
        kw["matches"] = m
    elif change == "drop_stat":
        kw["stats"] = exp.stats[1:]
    elif change == "edit_x_counts":
        runs = _runs(x_counts={"X1": 9, "X2": 3, "X3": 1, "X4": 1})
    elif change == "no_txn":
        kw["txns"] = {"match_results": {0: []}, "champion_patch_stats": {0: [("gold", 1)]}}
    elif change == "later_version":
        kw["txns"] = {t: {0: [("gold", 1)], 1: []} for t in og.TABLES}
        kw["latest"] = {"match_results": 1, "champion_patch_stats": 0}
    r = og.r13(_inputs(runs, **kw))
    assert r["checkable"]
    assert og.failing_parts(r) == parts, r


def test_r13_a_second_completed_row_is_a_and_its_txn_versions_are_not_g() -> None:
    runs = [*_runs(), *_runs(2)]
    runs.append(dict(runs[-1]))
    txns = {t: {0: [("gold", 1)], 1: [("gold", 2)]} for t in og.TABLES}
    r = og.r13(_inputs(runs, txns=txns, latest={t: 1 for t in og.TABLES}))
    assert r["run_id"] == 1 and og.failing_parts(r) == {"a"}


def test_r13_compares_timestamps_and_arrays_exactly() -> None:
    exp = og.compute(gc.ROWS)
    m = [dict(x) for x in exp.matches]
    m[7]["end_time"] = m[7]["end_time"] - timedelta(milliseconds=1)
    m[2]["x_checks"] = []
    r = og.r13(_inputs(_runs(), matches=m))
    assert og.failing_parts(r) == {"c", "e"}         # e: x_counts from the table differ
