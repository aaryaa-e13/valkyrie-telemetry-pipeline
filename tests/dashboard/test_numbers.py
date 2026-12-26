"""The arithmetic and the words of the pages (Phase 9)."""

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta

import pytest

from dashboard.numbers import (
    X_CHECKS,
    Z95,
    age,
    champions,
    checks_in_words,
    histogram,
    known,
    length,
    moment,
    patches,
    wilson,
)
from dashboard.source import flag_limit


@pytest.mark.parametrize("wins, games, low, high", [       # from Wilson's formula, by hand
    (5, 10, 0.236593, 0.763407), (0, 10, 0.0, 0.277533), (10, 10, 0.722467, 1.0),
    (1, 1, 0.206549, 1.0), (60, 100, 0.502003, 0.690598)])
def test_the_interval(wins: int, games: int, low: float, high: float) -> None:
    assert wilson(wins, games) == pytest.approx((low, high), abs=1e-6)


@pytest.mark.parametrize("games", [1, 2, 7, 50, 1000])
def test_its_ends_are_where_the_rate_is_just_believable(games: int) -> None:
    """What defines it: at each end, the seen rate is exactly Z95 deviations away."""
    for wins in range(games + 1):
        for end in wilson(wins, games):
            if 0 < end < 1:
                deviation = math.sqrt(end * (1 - end) / games)
                assert abs(wins / games - end) == pytest.approx(Z95 * deviation, rel=1e-9)


def test_no_games_give_no_interval() -> None:
    with pytest.raises(ValueError, match="no games"):
        wilson(0, 0)


def test_a_missing_number_is_not_known_and_never_zero() -> None:
    assert [known(x) for x in (None, 0, 12345, "blue")] == ["not known", "0", "12,345", "blue"]
    assert (length(None), length(0), length(2307)) == ("not known", "0 min 00 s", "38 min 27 s")
    assert moment(None) == "not known"
    assert moment(datetime(2026, 12, 26, 9, 5, tzinfo=UTC)) == "2026-12-26 09:05 UTC"


def test_patches_add_up_and_few_games_are_left_out() -> None:
    stats = [{"champion_id": c, "patch_version": p, "games": g, "wins": w}
             for c, p, g, w in (("a", "1", 10, 9), ("a", "2", 10, 1), ("b", "2", 4, 4))]
    everything = champions(stats, None, 1)
    assert [(r["champion"], r["games"], r["wins"]) for r in everything] == [("b", 4, 4),
                                                                            ("a", 20, 10)]
    assert [r["champion"] for r in champions(stats, None, 5)] == ["a"]
    assert [(r["champion"], r["win_rate"]) for r in champions(stats, "1", 1)] == [("a", 0.9)]
    assert champions(stats, "3", 1) == []


def test_the_newest_patch_comes_first_by_its_date_and_not_by_its_name() -> None:
    dates = [{"patch_version": p, "released_at": d and datetime(2026, d, 1, tzinfo=UTC)}
             for p, d in (("14.9", 1), ("14.10", 2), ("unknown", None))]
    stats = [{"patch_version": p} for p in ("14.9", "15.0", "14.10", "14.9")]
    assert patches(stats, dates) == ["14.10", "14.9", "15.0"]


def test_every_check_of_the_warehouse_has_its_words() -> None:
    from warehouse.dbt_run import PROJECT
    sql = (PROJECT / "models/marts/fct_match.sql").read_text(encoding="utf-8")
    named = {x for x in ("X1", "X2", "X3", "X4", "X5", "X6") if f"then '{x}'" in sql}
    assert named == set(X_CHECKS) and named
    assert checks_in_words(["X4", "X9"]) == [X_CHECKS["X4"], "Check X9 found something."]


def test_the_histogram_counts_everybody_once() -> None:
    steps = histogram([-0.1, 0.0, 0.49, 0.5, 2.0])
    assert [(s["from"], s["players"]) for s in steps] == [(-0.5, 1), (0.0, 2), (0.5, 1), (1.0, 0),
                                                          (1.5, 0), (2.0, 1)]
    assert histogram([]) == []


@pytest.mark.parametrize("minutes, said", [
    (-3, "less than a minute"), (0.9, "less than a minute"), (1, "1 minute"), (59, "59 minutes"),
    (60, "1 hour"), (150, "2 hours"), (1440, "1 day"), (4000, "2 days")])
def test_the_age(minutes: float, said: str) -> None:
    assert age(timedelta(minutes=minutes)) == said


def test_the_limit_is_dbts_own() -> None:
    assert flag_limit() == (1, 4.0)
