"""Cheaters (Phase 6b, D6b.1): without them every byte is as before; with them only kills change;
the manifest names them, and nothing else does."""

from __future__ import annotations

import dataclasses
import hashlib
import json
from collections import Counter
from datetime import UTC, datetime
from typing import Any

import pytest

from common.manifest_reader import ManifestError, parse_manifest
from simulator.cheating import is_cheater
from simulator.config import SimulatorConfig, load_config
from simulator.events import EventType, GameEvent
from simulator.generator import generate_events, planted_cheating
from simulator.manifest import build_manifest
from simulator.producer import PartitionOffsets

START = datetime(2026, 11, 14, 12, 0, 0, tzinfo=UTC)
CHEAT = load_config("simulator/config.cheat.yaml", env={}, overrides={"message_format": "json"})
HONEST = dataclasses.replace(CHEAT, cheater_fraction=0.0)
# Captured on 2026-12-23 from commit b690f7e, before this module existed: 5 matches at START,
# every message in send order. (config file, seed) -> (messages, sha256 of all their bytes)
BYTES = {
    ("config.yaml", 7): (318, "7c702130616d783ea11a281ce16c5ebf9350c7ed8f7eec7fca09cdad9602f642"),
    ("config.yaml", 42): (303, "bf3f86d96439b3d79b1ba7eb288d503fda20875958dd3a2c6b8b78e5269a8adc"),
    ("config.tiny.yaml", 7): (
        28, "51b58d3ceb6395429eba2bf30c5912683446ac011951b047c761214c2e285af3"),
    ("config.smoke.yaml", 42): (
        31, "72a35944e38bbf44cf1a2f9729c0dfd92fe9d3e4567c42bcfb56ed18a9939d94")}


def digest(events: list[GameEvent]) -> str:
    return hashlib.sha256(b"\n".join(e.to_json_bytes() for e in events)).hexdigest()


@pytest.mark.parametrize("file, seed", BYTES)
def test_without_cheaters_every_byte_is_as_before(file: str, seed: int) -> None:
    cfg = load_config(f"simulator/{file}", env={}, overrides={"seed": seed, "num_matches": 5})
    events = generate_events(cfg, START)
    assert (len(events), digest(events)) == BYTES[file, seed]


@pytest.fixture(scope="module")
def runs() -> tuple[list[GameEvent], list[GameEvent]]:
    return generate_events(HONEST, START), generate_events(CHEAT, START)


def test_only_the_player_and_the_champion_of_kills_change(
        runs: tuple[list[GameEvent], list[GameEvent]]) -> None:
    honest, cheat = runs
    assert len(honest) == len(cheat) and digest(honest) != digest(cheat)
    picks = {(e.match_id, e.player_id): e for e in cheat
             if e.event_type is EventType.CHAMPION_PICK}
    changed = 0
    for a, b in zip(honest, cheat, strict=True):
        if a == b:
            continue
        changed += 1
        assert b == dataclasses.replace(a, player_id=b.player_id, champion_id=b.champion_id)
        before, now = picks[a.match_id, a.player_id], picks[b.match_id, b.player_id]
        assert a.event_type is EventType.KILL and now.team == before.team
        assert now.champion_id == b.champion_id
        assert is_cheater(str(b.player_id), CHEAT.seed, CHEAT.cheater_fraction)
    planted = planted_cheating(CHEAT, cheat)
    # Expected: 68 picks of cheaters x 4.9 team kills x 0.4 taken over x 0.8 not theirs = 107.
    assert planted is not None and len(planted.changed) == changed and 70 < changed < 140


def test_cheaters_get_about_half_of_their_teams_kills(
        runs: tuple[list[GameEvent], list[GameEvent]]) -> None:
    """0.4 taken over, and one fifth of the rest: 0.52. The same players without cheating: 0.2."""
    planted = planted_cheating(CHEAT, runs[1])
    assert planted is not None and 5 <= len(planted.cheaters) <= 15          # 5 % of 200 players
    for events, low, high in ((runs[0], 0.15, 0.25), (runs[1], 0.45, 0.60)):
        team = {(e.match_id, e.player_id): e.team for e in events
                if e.event_type is EventType.CHAMPION_PICK}
        kills = Counter((e.match_id, team[e.match_id, e.player_id]) for e in events
                        if e.event_type is EventType.KILL)
        alone = [key for key in team if key[1] in planted.cheaters and sum(
            team.get((key[0], c)) == team[key] for c in planted.cheaters) == 1]
        got = sum(e.event_type is EventType.KILL and (e.match_id, e.player_id) in set(alone)
                  for e in events)
        assert low < got / sum(kills[m, team[m, p]] for m, p in alone) < high


def test_no_message_says_who_cheats(runs: tuple[list[GameEvent], list[GameEvent]]) -> None:
    text = b"\n".join(e.to_json_bytes() for e in runs[1]).decode().lower()
    assert [w for w in ("cheat", "strength", "fraction", "honest", "planted", "changed", "pool")
            if w in text] == []
    assert {tuple(e.to_dict()) for e in runs[1]} == {tuple(e.to_dict()) for e in runs[0]}


def test_a_run_can_have_players_of_its_own() -> None:
    cfg = dataclasses.replace(HONEST, player_pool_start=0)
    low, high = ({int(str(e.player_id)[2:]) for e in generate_events(c, START) if e.player_id}
                 for c in (cfg, HONEST))
    assert high == {n + 900_000 for n in low} and max(low) < 200


@pytest.mark.parametrize("wrong", [
    {"cheater_fraction": 1.1}, {"cheat_strength": -0.1}, {"player_pool_start": -1},
    {"player_pool_start": 999_900}])
def test_settings_out_of_range(wrong: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="invalid simulator config"):
        dataclasses.replace(CHEAT, **wrong)


# --- the manifest -----------------------------------------------------------------------------
def manifest(cfg: SimulatorConfig, events: list[GameEvent], lost: int = 0, **more: Any
             ) -> dict[str, Any]:
    ids = [e.event_id for e in events]
    m = build_manifest(
        run_id="cheat", config=cfg.public_dict(), topic_id="F_rleh6QQ-G9C3_3-lxn9w",
        start_time=START, events=events, delivered_ids=ids[lost:], failed_ids=ids[:lost],
        partitions_by_match={e.match_id: {0} for e in events},
        offsets_by_partition={0: PartitionOffsets(0, len(ids) - lost - 1, len(ids) - lost)}, **more)
    return dict(json.loads(json.dumps(m)))


def test_the_manifest_names_the_cheaters(runs: tuple[list[GameEvent], list[GameEvent]]) -> None:
    planted = planted_cheating(CHEAT, runs[1])
    assert planted is not None
    got = parse_manifest(manifest(CHEAT, runs[1], cheating=planted)).cheating
    assert got is not None and got.cheaters == planted.cheaters
    assert (got.cheater_fraction, got.cheat_strength) == (0.05, 0.4)
    assert got.kills_changed == len(planted.changed)
    # Only kills that were delivered are counted.
    lost = parse_manifest(manifest(CHEAT, runs[1], lost=2000, cheating=planted)).cheating
    assert lost is not None and 0 < lost.kills_changed < got.kills_changed
    with pytest.raises(ValueError, match="who cheated"):
        manifest(CHEAT, runs[1])


def test_an_honest_run_must_say_that_nobody_cheated(
        runs: tuple[list[GameEvent], list[GameEvent]]) -> None:
    m = manifest(HONEST, runs[0], cheating=planted_cheating(HONEST, runs[0]))
    assert m["manifest_version"] == 8 and m["cheating"] is None
    assert parse_manifest(m).cheating is None
    del m["cheating"]                                    # not said is not "nobody"
    with pytest.raises(ManifestError, match="invalid cheating"):
        parse_manifest(m)


@pytest.mark.parametrize("break_it", [
    lambda m: m.pop("cheating"),
    lambda m: m.update(cheating=None),
    lambda m: m["cheating"].pop("cheaters"),
    lambda m: m["cheating"].update(cheaters=m["cheating"]["cheaters"] * 2),
    lambda m: m["cheating"].update(cheater_fraction=0)])
def test_a_version_7_manifest_without_a_usable_block_is_refused(
        break_it: Any, runs: tuple[list[GameEvent], list[GameEvent]]) -> None:
    m = manifest(CHEAT, runs[1], cheating=planted_cheating(CHEAT, runs[1]))
    break_it(m)
    with pytest.raises(ManifestError, match="invalid cheating"):
        parse_manifest(m)


def test_an_older_manifest_needs_no_such_block(
        runs: tuple[list[GameEvent], list[GameEvent]]) -> None:
    m = manifest(HONEST, runs[0])
    del m["cheating"]
    assert parse_manifest({**m, "manifest_version": 6}).cheating is None
