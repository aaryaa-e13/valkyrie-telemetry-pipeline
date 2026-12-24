"""How many planted cheaters does marts.player_flags find, and how many honest players does it flag?
(Phase 6b, D6b.4.) Not a test_*.py file: seeds 101 to 110 are for one single run.

    .venv/bin/python -m tests.warehouse.measure_flags 1-10        to look at while working
    .venv/bin/python -m tests.warehouse.measure_flags 101-110     the measurement

The simulator's events go straight into raw of a scratch database (no Kafka, no lake), then the real
dbt models run. The truth comes from the simulator, as in a run's manifest. Every seed has 200
players of its own, 5 % of them cheat with strength 0.4, about 10 matches each.

The second table is the honest half: 1 in 10 honest players is simply better and gets 10 % of the
team's kills on top, with about 20 matches each. The rule cannot know why somebody gets more.

Fixed before the model existed (plan, section 6): at the project's limit at least 65 % found, and
at most 0.2 % of the honest players flagged. Exit codes: 0 reached, 1 not reached, 2 nothing to
measure."""

from __future__ import annotations

import dataclasses
import sys
import tempfile
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import psycopg

from simulator.cheating import share
from simulator.config import SimulatorConfig, load_config
from simulator.events import EventType, GameEvent
from simulator.generator import generate_matches, planted_cheating
from tests.warehouse.builds import build, snapshot
from tests.warehouse.conftest import scratch_database
from tests.warehouse.random_matches import Row, event, load_rows
from warehouse.dbt_run import PROJECT, ROOT
from warehouse.loader.load import prepare_database

MIN_FOUND, MAX_FALSE = 0.65, 0.002
LIMITS = (2, 3, 4, 5)
START = datetime(2026, 11, 5, tzinfo=UTC)
BETTER_FRACTION, BETTER_STRENGTH = 0.1, 0.1
HONEST, CHEATER, BETTER = "honest", "cheater", "better"


@dataclass(frozen=True)
class Player:
    kind: str
    score: float | None                    # None: too few matches, no row
    flagged: bool


def config(seed: int, matches: int, fraction: float) -> SimulatorConfig:
    base = load_config(ROOT / "simulator" / "config.cheat.yaml", env={})
    return dataclasses.replace(base, seed=seed, num_matches=matches, cheater_fraction=fraction,
                               player_pool_start=seed * 1000)


def with_better_players(match: Sequence[GameEvent], seed: int, better: frozenset[str]
                        ) -> list[GameEvent]:
    """Better players take over kills of their team."""
    picks = {e.player_id: e for e in match if e.event_type is EventType.CHAMPION_PICK}
    out = []
    for e in match:
        if e.event_type is EventType.KILL:
            for name in sorted(better & {str(p) for p in picks}):
                if picks[name].team == picks[e.player_id].team \
                        and share("better kill", seed, e.event_id, name) < BETTER_STRENGTH:
                    e = dataclasses.replace(e, player_id=name,
                                            champion_id=picks[name].champion_id)
                    break
        out.append(e)
    return out


def one_seed(seed: int, matches: int, fraction: float, better: bool
             ) -> tuple[list[Row], dict[str, str]]:
    """The rows of raw.events, and player -> honest, cheater or better."""
    cfg = config(seed, matches, fraction)
    by_match = list(generate_matches(cfg, START))
    events = [e for m in by_match for e in m]
    planted = planted_cheating(cfg, events)
    cheaters = planted.cheaters if planted else frozenset()
    kinds = {str(e.player_id): CHEATER if e.player_id in cheaters else
             BETTER if better and share("better", seed, e.player_id) < BETTER_FRACTION else HONEST
             for e in events if e.event_type is EventType.CHAMPION_PICK}
    if better:                                            # but no kill of a cheater
        names = frozenset(p for p, kind in kinds.items() if kind == BETTER)
        cheats_kills = {e.event_id for e in events
                        if e.event_type is EventType.KILL and e.player_id in cheaters}
        events = [e if e.event_id in cheats_kills else new
                  for m in by_match
                  for e, new in zip(m, with_better_players(m, seed, names), strict=True)]
    names_of_columns = ("player_id", "champion_id", "team", "victim_id", "item_id", "gold",
                        "winning_team", "duration_s")
    return [event(str(e.event_type.value), e.match_id, e.event_time, e.patch_version, e.region,
                  event_id=e.event_id, match_seq=e.match_seq,
                  **{c: getattr(e, c) for c in names_of_columns}) for e in events], kinds


def measure(seeds: Sequence[int], matches: int, fraction: float = 0.05, better: bool = False
            ) -> tuple[list[Player], int]:
    """Every player of these seeds with what the real models say, and the number of events."""
    rows: list[Row] = []
    kinds: dict[str, str] = {}
    for seed in seeds:
        new, who = one_seed(seed, matches, fraction, better)
        assert not kinds.keys() & who.keys()                # no player in two seeds
        rows += new
        kinds.update(who)
    with scratch_database() as db, tempfile.TemporaryDirectory() as tmp:
        with psycopg.connect(**db, autocommit=True) as conn:
            prepare_database(conn)
            load_rows(conn, 1, rows)
            conn.execute("analyze raw.events")
        assert build(db, Path(tmp), seeds=PROJECT / "seeds") == {}
        found = {r["player_id"]: r for r in
                 snapshot(db, "", {"player_flags": "player_id"})["player_flags"]}
    assert found.keys() <= kinds.keys()
    return [Player(kind, *((found[p]["score"], found[p]["flagged"]) if p in found
                           else (None, False))) for p, kind in kinds.items()], len(rows)


def counts(players: Sequence[Player], limit: float | None = None) -> dict[str, tuple[int, int]]:
    """kind -> (flagged, all). `limit`: another one than the project's own."""
    def hit(p: Player) -> bool:
        return p.flagged if limit is None else p.score is not None and p.score >= limit
    return {kind: (sum(hit(p) for p in players if p.kind == kind),
                   sum(p.kind == kind for p in players)) for kind in (CHEATER, HONEST, BETTER)}


def judge(found: dict[str, tuple[int, int]]) -> tuple[int, str]:
    """(exit code, sentence) for the project's own limit."""
    (hits, cheaters), (wrong, honest) = found[CHEATER], found[HONEST]
    if cheaters == 0 or honest == 0:
        return 2, "nothing to measure: no cheaters or no honest players in these runs"
    text = (f"found {hits} of {cheaters} cheaters ({hits / cheaters:.1%}, wanted at least "
            f"{MIN_FOUND:.0%}); flagged {wrong} of {honest} honest players ({wrong / honest:.2%}, "
            f"allowed {MAX_FALSE:.1%})")
    good = hits / cheaters >= MIN_FOUND and wrong / honest <= MAX_FALSE
    return (0, f"REACHED: {text}") if good else (1, f"NOT REACHED: {text}")


def table(title: str, players: Sequence[Player]) -> None:
    print(f"\n{title}\n\n| Score at least | Cheaters found | Honest players flagged | Better "
          "players flagged | Of all flags, right |\n|---|---|---|---|---|")
    for limit in LIMITS:
        n = counts(players, limit)
        every = sum(hits for hits, _ in n.values())
        cells = [f"{hits} of {of} ({hits / of:.2%})" if of else "-" for hits, of in n.values()]
        right = f"{n[CHEATER][0] / every:.0%}" if every else "-"
        print(f"| {limit} | {' | '.join(cells)} | {right} |")


def main(argv: Sequence[str]) -> int:
    first, last = (int(x) for x in argv[0].split("-"))
    seeds, t0 = range(first, last + 1), time.monotonic()
    plain, events = measure(seeds, 200)
    table(f"Seeds {argv[0]}, about 10 matches per player, {events:,} events", plain)
    code, text = judge(counts(plain))
    more, events = measure(seeds, 400, better=True)
    table(f"The same seeds, 1 in 10 honest players is better, about 20 matches per player, "
          f"{events:,} events", more)
    print(f"\n{text}\nseconds: {time.monotonic() - t0:.0f}")
    return code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
