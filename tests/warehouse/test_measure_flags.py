"""The measuring of the flags (D6b.4): its judgement, and that it cannot call nothing a success."""

from __future__ import annotations

from collections import Counter

import pytest

from tests.warehouse.measure_flags import (
    BETTER,
    CHEATER,
    HONEST,
    Player,
    counts,
    judge,
    measure,
    one_seed,
)


@pytest.mark.parametrize("cheaters, honest, code, words", [
    ((65, 100), (2, 1000), 0, "REACHED"),
    ((64, 100), (0, 1000), 1, "NOT REACHED"),
    ((100, 100), (3, 1000), 1, "NOT REACHED"),
    ((0, 0), (0, 1000), 2, "nothing to measure"),
    ((5, 5), (0, 0), 2, "nothing to measure")])
def test_the_two_fixed_numbers(cheaters: tuple[int, int], honest: tuple[int, int], code: int,
                               words: str) -> None:
    got, text = judge({CHEATER: cheaters, HONEST: honest, BETTER: (0, 0)})
    assert got == code and text.startswith(words)


def test_a_player_without_a_row_counts_as_not_found() -> None:
    players = [Player(CHEATER, None, False), Player(CHEATER, 4.5, True), Player(HONEST, 3.9, False)]
    assert counts(players) == {CHEATER: (1, 2), HONEST: (0, 1), BETTER: (0, 0)}
    assert counts(players, 3) == {CHEATER: (1, 2), HONEST: (1, 1), BETTER: (0, 0)}


def test_better_players_take_no_kill_of_a_cheater() -> None:
    plain, _ = one_seed(3, 60, 0.05, better=False)
    rows, kinds = one_seed(3, 60, 0.05, better=True)
    moved = [(a["player_id"], b["player_id"]) for a, b in zip(plain, rows, strict=True) if a != b]
    assert len(moved) > 10 and set(kinds.values()) == {CHEATER, HONEST, BETTER}
    assert {kinds[to] for _, to in moved} == {BETTER}
    assert CHEATER not in {kinds[old] for old, _ in moved}


def test_who_plays_too_seldom_is_not_found_through_the_whole_script() -> None:
    """About two matches per player: many cheaters have no row in player_flags."""
    rows, kinds = one_seed(1, 40, 0.2, better=False)
    picks = Counter(r["player_id"] for r in rows if r["event_type"] == "champion_pick")
    players, events = measure([1], 40, fraction=0.2)
    assert events == len(rows) and [p.kind for p in players] == list(kinds.values())
    seldom = [p for name, p in zip(kinds, players, strict=True) if picks[name] < 3]
    others = [p for name, p in zip(kinds, players, strict=True) if picks[name] >= 3]
    assert sum(p.kind == CHEATER for p in seldom) > 5 and len(others) > 20
    assert {(p.score, p.flagged) for p in seldom} == {(None, False)}
    assert all(p.score is not None and p.flagged == (p.score >= 4) for p in others)


def test_without_cheaters_there_is_nothing_to_measure() -> None:
    players, events = measure([1], 20, fraction=0.0)
    assert events > 400 and judge(counts(players))[0] == 2
