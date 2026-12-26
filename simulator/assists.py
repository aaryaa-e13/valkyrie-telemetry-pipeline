"""Schema version 2: a kill says how many players helped (Phase 5, D5.6).

The numbers come from hashes of their own, so nothing else in a run moves: the same seed gives the
same ids, times and players in both versions. In the real matches that we looked at, one kill in
five does not say who helped (574 of 2,829); those stay empty here too.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Iterable

from simulator.cheating import share
from simulator.events import EventType, GameEvent

NOT_RECORDED = 0.2


def of(event_id: str, seed: int, players_per_team: int) -> int | None:
    """0 to all the other players of the killer's team; None in one kill of five."""
    if share("assists?", seed, event_id) < NOT_RECORDED:
        return None
    return int(share("assists", seed, event_id) * players_per_team)


def upgrade(events: Iterable[GameEvent], seed: int, players_per_team: int) -> list[GameEvent]:
    """The same events in schema version 2."""
    return [dataclasses.replace(
        e, schema_version=2,
        assists=(of(e.event_id, seed, players_per_team) if e.event_type is EventType.KILL
                 else None)) for e in events]
