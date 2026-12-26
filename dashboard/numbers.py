"""The arithmetic and the plain words of the pages, without Streamlit and without a database."""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timedelta
from typing import Any

Z95 = 1.959963984540054             # 95 % of a normal distribution lies within this many deviations
NOT_KNOWN = "not known"
Row = dict[str, Any]
X_CHECKS = {
    "X1": "The start or the end of the match is missing.",
    "X2": "The numbers of its events have a gap or a double.",
    "X3": "The two teams have a different number of players, or no players at all.",
    "X4": "The match has more than one end."}


def known(value: Any) -> str:
    """A missing number is "not known". It is never a 0."""
    return NOT_KNOWN if value is None else f"{value:,}" if isinstance(value, int) else str(value)


def wilson(wins: int, games: int) -> tuple[float, float]:
    """The 95 % interval of a win rate (Wilson, 1927). Unlike "rate plus or minus", it stays between
    0 and 1 and is honest for few games: 1 win in 1 game gives 21 % to 100 %."""
    if games <= 0:
        raise ValueError("no games, no win rate")
    rate, z2 = wins / games, Z95 * Z95
    middle = (rate + z2 / (2 * games)) / (1 + z2 / games)
    half = Z95 * math.sqrt(rate * (1 - rate) / games + z2 / (4 * games * games)) / (1 + z2 / games)
    # Exactly 0 and 1 where the formula says so: rounding would leave 0.0000000000000000002.
    return 0.0 if wins == 0 else middle - half, 1.0 if wins == games else middle + half


def champions(stats: Iterable[Mapping[str, Any]], patch: str | None, least_games: int) -> list[Row]:
    """One row per champion: on one patch, or (None) added up over all. Best win rate first."""
    total: dict[str, list[int]] = {}
    for r in stats:
        if patch in (None, r["patch_version"]):
            t = total.setdefault(r["champion_id"], [0, 0])
            t[0] += r["games"]
            t[1] += r["wins"]
    out = []
    for name, (games, wins) in total.items():
        if games >= least_games:
            low, high = wilson(wins, games)
            out.append({"champion": name, "games": games, "wins": wins, "win_rate": wins / games,
                        "low": low, "high": high, "holds_half": low <= 0.5 <= high})
    return sorted(out, key=lambda r: (-r["win_rate"], -r["games"], r["champion"]))


def patches(stats: Iterable[Mapping[str, Any]], dim_patch: Iterable[Mapping[str, Any]]
            ) -> list[str]:
    """The patches that have games, the newest first. One without a known date comes last."""
    dates = {p["patch_version"]: p["released_at"] for p in dim_patch}
    names = sorted({r["patch_version"] for r in stats})
    return sorted(names, key=lambda n: -dates[n].timestamp() if dates.get(n) else math.inf)


def checks_in_words(checks: Sequence[str]) -> list[str]:
    return [X_CHECKS.get(c, f"Check {c} found something.") for c in checks]


def histogram(scores: Iterable[float], width: float = 0.5) -> list[Row]:
    """How many players have a score in each step of `width`; empty steps in between included."""
    counts: dict[int, int] = {}
    for s in scores:
        step = math.floor(s / width)
        counts[step] = counts.get(step, 0) + 1
    return [{"from": i * width, "to": (i + 1) * width, "players": counts.get(i, 0)}
            for i in range(min(counts), max(counts) + 1)] if counts else []


def length(seconds: int | None) -> str:
    """Minutes and seconds, as a clock shows them."""
    return NOT_KNOWN if seconds is None else f"{seconds // 60}:{seconds % 60:02d}"


def moment(at: datetime | None) -> str:
    return NOT_KNOWN if at is None else f"{at:%Y-%m-%d %H:%M} UTC"


def age(span: timedelta) -> str:
    """How old something is, in one unit."""
    minutes = max(0, int(span.total_seconds() // 60))
    for size, unit in ((1440, "days"), (60, "h"), (1, "min")):
        if minutes >= size:
            n = minutes // size
            return "1 day" if (n, unit) == (1, "days") else f"{n} {unit}"
    return "under 1 min"
