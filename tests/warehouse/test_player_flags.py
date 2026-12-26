"""marts.player_flags on hand-written matches (D6b.2): the score, which matches count, the limit
itself, and flags after three loads against one full build.

The scores are worked out by hand. T = all kills of the player's team in the matches that count:
expected = T / 5, score = (kills - T / 5) / sqrt(T x 0.2 x 0.8)."""

from __future__ import annotations

import re
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

import psycopg
import pytest

from tests.warehouse.builds import build, snapshot
from tests.warehouse.conftest import scratch_database
from tests.warehouse.random_matches import SENTINEL, START, Row, event, load_rows
from warehouse.dbt_run import PROJECT
from warehouse.loader.load import prepare_database

A, B = [f"a{i}" for i in range(1, 6)], [f"b{i}" for i in range(1, 6)]
C, D = [f"c{i}" for i in range(1, 6)], [f"d{i}" for i in range(1, 6)]


def match(name: str, blue: Sequence[str], red: Sequence[str], kills: dict[str, int],
          end: bool = True) -> list[Row]:
    """One match; `kills`: player -> number. The victim is always the other team's first player."""
    kinds: list[tuple[str, dict[str, Any]]] = [("match_start", {})]
    for team, names in (("blue", blue), ("red", red)):
        kinds += [("champion_pick", {"player_id": p, "champion_id": "ch_a", "team": team})
                  for p in names]
    kinds += [("kill", {"player_id": p, "champion_id": "ch_a",
                        "victim_id": red[0] if p in blue else blue[0]})
              for p, n in kills.items() for _ in range(n)]
    kinds += [("match_end", {"winning_team": "blue", "duration_s": 900})] if end else []
    return [event(kind, name, START, "14.3", "EUW", event_id=f"{name}-{i:02d}", match_seq=i, **more)
            for i, (kind, more) in enumerate(kinds, start=1)]


def flags(db: dict[str, Any], prefix: str = "") -> dict[str, tuple[Any, ...]]:
    """player -> (matches, kills, expected kills, score, flagged)."""
    return {r["player_id"]: (r["n_matches"], r["kills"], round(r["expected_kills"], 4),
                             round(r["score"], 4), r["flagged"])
            for r in snapshot(db, prefix, {"player_flags": "player_id"})["player_flags"]}


# --- one load, every kind of match -----------------------------------------------------------
def rows_of_one_load() -> list[Row]:
    rows = []
    for i in (1, 2, 3):
        rows += match(f"m{i}", A, B, {"a1": 8, "a2": 2, **dict.fromkeys(B, 1)})
    # Five matches that do not count, though a1 has every kill of the team in them.
    rows += match("no-end", A, B, {"a1": 10}, end=False)
    rows += match("four", A[:4], B[:4], {"a1": 10})
    for pick in (5, 10):                                                    # a5's, b5's
        placeholder = match(f"placeholder-{pick}", A, B, {"a1": 10})
        placeholder[pick].update(player_id="0", quality_flags=[SENTINEL])
        rows += placeholder
    # Five known players and a sixth pick with a placeholder on each side: whose kills are missing?
    six = match("six", [*A, "a6"], [*B, "b6"], {"a1": 10})
    for pick in (6, 12):
        six[pick].update(player_id="0", quality_flags=[SENTINEL])
    rows += six
    # The limit itself: 13 of 25 is a score of exactly 4, 12 of 25 is 3.5. Team D never kills, and
    # d5 is there twice only, e5 once.
    rows += match("l1", C, D, {"c1": 5, "c2": 4})
    rows += match("l2", C, D, {"c1": 4, "c2": 4})
    rows += match("l3", C, [*D[:4], "e5"], {"c1": 4, "c2": 4})
    return rows


WANT = {
    "a1": (3, 24, 6.0, 8.2158, True),                              # 18 / sqrt(4.8)
    "a2": (3, 6, 6.0, 0.0, False),
    **dict.fromkeys(A[2:], (3, 0, 6.0, -2.7386, False)),           # -6 / sqrt(4.8)
    **dict.fromkeys(B, (3, 3, 3.0, 0.0, False)),
    "c1": (3, 13, 5.0, 4.0, True), "c2": (3, 12, 5.0, 3.5, False),
    **dict.fromkeys(C[2:], (3, 0, 5.0, -2.5, False)),
    **dict.fromkeys(D[:4], (3, 0, 0.0, 0.0, False))}


def test_the_hand_written_scores(tmp_path: Path) -> None:
    with scratch_database() as db, psycopg.connect(**db, autocommit=True) as conn:
        prepare_database(conn)
        load_rows(conn, 1, rows_of_one_load())
        assert build(db, tmp_path) == {}
        assert flags(db) == WANT
        versions = conn.execute("select distinct rule_version from marts.player_flags").fetchall()
    assert versions == [(1,)]


def test_no_player_of_a_real_match_gets_a_score(tmp_path: Path) -> None:
    """The code of a real match begins with rm_. The same rows under another name are flagged."""
    kills = {"a1": 8, "a2": 2}
    with scratch_database() as db, psycopg.connect(**db, autocommit=True) as conn:
        prepare_database(conn)
        load_rows(conn, 1, [r for i in (1, 2, 3) for r in match(f"rm_{i}", A, B, kills)])
        assert build(db, tmp_path / "real") == {}
        assert flags(db) == {}
        complete = conn.execute("select count(*) from marts.fct_match where complete")
        assert complete.fetchone() == (3,)
        # Real matches do not move the score of a player who is in both kinds either.
        few = {"a1": 2, "a2": 3}
        load_rows(conn, 2, [r for i in (1, 2, 3) for r in match(f"m{i}", A, B, few)])
        assert build(db, tmp_path / "both") == {}
        assert flags(db)["a1"][:2] == (3, 6)


# --- a flag that comes, goes and comes back ----------------------------------------------------
def three_loads() -> dict[int, list[Row]]:
    """Load 1: three matches that count, a1 has 10 of 15 kills, and a fourth one without its end.
    Load 2: five late kills by a2 for the old match m1. Load 3: the fourth match's end, replayed."""
    first = [*match("m1", A, B, {"a1": 4, "a2": 1}), *match("m2", A, B, {"a1": 3, "a2": 2}),
             *match("m3", A, B, {"a1": 3, "a2": 2})]
    fourth = match("m4", A, B, {"a1": 5})
    late = [event("kill", "m1", START, "14.3", "EUW", event_id=f"late-{i}", match_seq=20 + i,
                  player_id="a2", champion_id="ch_a", victim_id="b1", source="late")
            for i in range(5)]
    return {1: [*first, *fourth[:-1]], 2: late, 3: [{**fourth[-1], "origin": "replay"}]}


A1_AFTER = {1: (3, 10, 3.0, 4.5185, True),                         # 7 / sqrt(2.4)
            2: (3, 10, 4.0, 3.3541, False),                        # 6 / sqrt(3.2)
            3: (4, 15, 5.0, 5.0, True)}                            # 10 / sqrt(4)


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Any]]:
    tmp, out = tmp_path_factory.mktemp("flags"), {}
    with scratch_database() as db, psycopg.connect(**db, autocommit=True) as conn:
        prepare_database(conn)
        for load, rows in three_loads().items():
            load_rows(conn, load, rows)
            assert build(db, tmp / "normal") == {}
            assert build(db, tmp / "full", f"full{load}_") == {}
            out[load] = (flags(db), flags(db, f"full{load}_"))
    yield out


@pytest.mark.parametrize("load", [1, 2, 3])
def test_after_each_load_as_from_nothing(load: int, built: dict[int, Any]) -> None:
    normal, full = built[load]
    assert normal == full and len(normal) == 10
    assert normal["a1"] == A1_AFTER[load]


# --- what the project may not know -------------------------------------------------------------
def test_the_dbt_project_knows_nothing_of_the_manifest() -> None:
    """The rule must find them from the kills alone."""
    words = re.compile(r"cheat|manifest|planted|takes?_over|strength", re.I)
    files = [f for f in PROJECT.rglob("*") if f.is_file() and f.suffix in (".sql", ".yml", ".csv")
             and not {"target", "logs"} & set(f.relative_to(PROJECT).parts)]
    assert len(files) > 20
    assert [(f.name, words.findall(f.read_text())) for f in files if words.search(f.read_text())
            ] == []
