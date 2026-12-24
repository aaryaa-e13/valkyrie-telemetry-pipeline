"""Cheaters, planted on purpose (Phase 6b, DECISIONS D6b.1). Off when cheater_fraction is 0.

A cheater takes over some of the kills of the own team. Only the kill's player and champion
change, before anything is sent: same event ids, same times, same number of events. Nothing in a
message says who cheats; only the run manifest knows (`cheating`, manifest v7).

How they are chosen (own hashes, so the generator's random numbers do not move):
    cheater    iff share("who", seed, player_id) < cheater_fraction
    takes over iff share("kill", seed, event_id, player_id) < cheat_strength
If a team has several cheaters, they are asked in the order of their ids; the first one wins.
"""

from __future__ import annotations

import dataclasses
import hashlib
from collections.abc import Sequence
from dataclasses import dataclass

from simulator.events import EventType, GameEvent


@dataclass(frozen=True)
class Planted:
    """What a run did, for the manifest."""

    cheaters: frozenset[str]          # every cheater with a pick in this run
    changed: frozenset[str]           # event ids of the kills that got another player


def share(*parts: object) -> float:
    """A number from 0 to 1 that depends on `parts` only."""
    digest = hashlib.sha256(":".join(map(str, parts)).encode()).digest()
    return int.from_bytes(digest[:8], "big") / 2**64


def is_cheater(player_id: str, seed: int, fraction: float) -> bool:
    return share("who", seed, player_id) < fraction


def plant(match: Sequence[GameEvent], seed: int, fraction: float, strength: float
          ) -> list[GameEvent]:
    """One match's events, in which cheaters took over kills of their team."""
    picks = {e.player_id: e for e in match if e.event_type is EventType.CHAMPION_PICK}
    cheats: dict[str | None, list[GameEvent]] = {}         # team -> its cheaters' picks
    for _, pick in sorted(picks.items(), key=lambda item: str(item[0])):
        if is_cheater(str(pick.player_id), seed, fraction):
            cheats.setdefault(pick.team, []).append(pick)
    out = []
    for e in match:
        if e.event_type is EventType.KILL:
            for pick in cheats.get(picks[e.player_id].team, []):
                if share("kill", seed, e.event_id, pick.player_id) < strength:
                    e = dataclasses.replace(e, player_id=pick.player_id,
                                            champion_id=pick.champion_id)
                    break
        out.append(e)
    return out


def compare(events: Sequence[GameEvent], honest: Sequence[GameEvent], seed: int, fraction: float
            ) -> Planted:
    """What was planted: these events against the same run without cheaters."""
    before = {e.event_id: e.player_id for e in honest}
    players = {str(e.player_id) for e in events if e.event_type is EventType.CHAMPION_PICK}
    return Planted(
        cheaters=frozenset(p for p in players if is_cheater(p, seed, fraction)),
        changed=frozenset(e.event_id for e in events if e.player_id != before[e.event_id]))
