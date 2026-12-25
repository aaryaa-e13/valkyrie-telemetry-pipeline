"""Simulator configuration.

Precedence (later wins): dataclass defaults < YAML file < environment < CLI flags.

Environment variables:
    KAFKA_BOOTSTRAP_SERVERS, TOPIC_NAME, LOG_LEVEL, SCHEMA_REGISTRY_URL, and SIM_<FIELD_NAME_UPPER>
    for any other field, e.g. SIM_SEED=7, SIM_NUM_MATCHES=100.
"""

from __future__ import annotations

import dataclasses
import os
import types
import typing
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import yaml

from common.registry import DEFAULT_URL
from simulator import corrupt
from simulator.catalog import CHAMPIONS
from simulator.events import SCHEMA_VERSION, SCHEMA_VERSIONS, GameEvent
from simulator.schedule import (
    BAD_COPY_ORDERS,
    DUP_REALTIME_MAX_W,
    ORDER_BAD_FIRST,
    SHUFFLE_REALTIME_MAX_W,
    LatenessConfig,
    MixConfig,
)

PACE_BACKFILL = "backfill"
PACE_REALTIME = "realtime"
PACES = (PACE_BACKFILL, PACE_REALTIME)
FORMAT_AVRO, FORMAT_JSON = "avro", "json"
FORMATS = (FORMAT_AVRO, FORMAT_JSON)

MAX_PLAYERS = 1_000_000          # the quality gates know player ids as p_ and six digits

# Env vars with names shared with other components (not SIM_-prefixed).
_ENV_ALIASES = {
    "bootstrap_servers": "KAFKA_BOOTSTRAP_SERVERS",
    "topic": "TOPIC_NAME",
    "log_level": "LOG_LEVEL",
    "registry_url": "SCHEMA_REGISTRY_URL",
}


@dataclass(frozen=True)
class SimulatorConfig:
    """All simulator settings. See simulator/config.yaml for descriptions."""

    # Generation
    seed: int = 42
    num_matches: int = 2
    players_per_team: int = 5
    player_pool_size: int = 5000
    player_pool_start: int = 0          # the first player's number
    kills_per_match_min: int = 5
    kills_per_match_max: int = 15
    items_per_player_min: int = 2
    items_per_player_max: int = 6
    match_duration_s_min: int = 1200
    match_duration_s_max: int = 2400
    match_interval_s: int = 30
    patch_version: str = "14.3"
    regions: tuple[str, ...] = ("EUW", "NA", "KR", "BR")
    start_time: datetime | None = None  # None = "now" at run time

    # Kafka
    bootstrap_servers: str = "localhost:9092"
    topic: str = "game-events"
    client_id: str = "valkyrie-simulator"
    flush_timeout_s: float = 30.0
    rate_per_s: float = 0.0  # 0 = send as fast as possible (backfill pace only)

    # How an event lies in Kafka (Phase 5, D5.3). What the events are does not depend on it.
    message_format: str = FORMAT_AVRO   # "avro" (needs the registry at the start) or "json"
    registry_url: str = DEFAULT_URL
    event_schema: int = SCHEMA_VERSION  # 2: kills carry `assists` (needs rules version 3 or later)

    # Pacing (when events are sent; never changes what the events are)
    pace: str = PACE_BACKFILL     # "backfill" or "realtime"
    time_scale: float = 1.0       # 10 = game time runs ten times faster

    # Deliberate lateness (see simulator/schedule.py for the exact formula)
    late_fraction: float = 0.0          # share of events sent late; 0 = off
    late_too_late_share: float = 0.2    # share of the late events in the "very" band
    assumed_watermark_s: float = 60.0   # = the silver job's WATERMARK_DELAY_S (D2.4)

    # Deliberate bad data (Phase 3 slice 2, simulator/corrupt.py); 0 = off
    bad_fraction: float = 0.0           # share of events that get one fault
    bad_kinds: tuple[str, ...] = ()     # enabled fault kinds; empty = every kind
    avro_damage_fraction: float = 0.0   # share of events whose Avro message is damaged (Phase 5)

    # Duplicates, shuffle, bad copies (Phase 4 slice 5a, manifest v5, D4.4); 0 = off
    dup_fraction: float = 0.0           # share of events sent twice (exact byte copy)
    shuffle_window_s: float = 0.0       # each event sent up to this much later than planned
    bad_copy_fraction: float = 0.0      # share of events with an extra keyed-bad copy
    bad_copy_order: str = ORDER_BAD_FIRST   # "bad_first" or "valid_first"

    # Cheaters (Phase 6b, simulator/cheating.py, manifest v7); 0 = off
    cheater_fraction: float = 0.0       # share of the players that cheat
    cheat_strength: float = 0.4         # how often a cheater takes over a kill of the own team

    # Output
    manifest_dir: str = "manifests"
    manifest_include_event_ids: bool = True
    log_level: str = "INFO"

    def __post_init__(self) -> None:
        self.validate()

    def validate(self) -> None:
        """Raise ValueError if settings are inconsistent."""
        errors: list[str] = []
        if self.num_matches < 0:
            errors.append("num_matches must be >= 0")
        if self.players_per_team < 1:
            errors.append("players_per_team must be >= 1")
        if 2 * self.players_per_team > len(CHAMPIONS):
            errors.append(f"players_per_team must be <= {len(CHAMPIONS) // 2} (unique champions)")
        if self.player_pool_size < 2 * self.players_per_team:
            errors.append("player_pool_size must be >= 2 * players_per_team")
        if not 0 <= self.player_pool_start <= MAX_PLAYERS - self.player_pool_size:
            errors.append(f"player numbers have six digits: need 0 <= player_pool_start and "
                          f"player_pool_start + player_pool_size <= {MAX_PLAYERS}")
        for lo, hi in (
            ("kills_per_match_min", "kills_per_match_max"),
            ("items_per_player_min", "items_per_player_max"),
            ("match_duration_s_min", "match_duration_s_max"),
        ):
            if not 0 <= getattr(self, lo) <= getattr(self, hi):
                errors.append(f"need 0 <= {lo} <= {hi}")
        if self.match_duration_s_min < 1:
            errors.append("match_duration_s_min must be >= 1")
        if self.rate_per_s < 0:
            errors.append("rate_per_s must be >= 0")
        if self.message_format not in FORMATS:
            errors.append(f"message_format must be one of {list(FORMATS)}")
        if self.event_schema not in SCHEMA_VERSIONS:
            errors.append(f"event_schema must be one of {list(SCHEMA_VERSIONS)}")
        if self.avro_damage_fraction > 0 and self.message_format != FORMAT_AVRO:
            errors.append("avro_damage_fraction needs message_format avro")
        if self.pace not in PACES:
            errors.append(f"pace must be one of {list(PACES)}")
        if not self.time_scale > 0:
            errors.append("time_scale must be > 0")
        if self.pace == PACE_REALTIME and self.rate_per_s > 0:
            errors.append("rate_per_s cannot be used with pace=realtime (the clock sets the rate)")
        try:
            self.lateness()
        except ValueError as exc:
            errors.append(str(exc))
        if not self.regions:
            errors.append("regions must not be empty")
        if not 0.0 <= self.bad_fraction <= 1.0:
            errors.append("bad_fraction must be in [0, 1]")
        try:
            corrupt.check_kinds(self.bad_kinds)        # checked even when bad mode is off
            kinds = self.enabled_bad_kinds()
        except ValueError as exc:
            errors.append(str(exc))
        else:
            if "new_region" in kinds and corrupt.NEW_REGION in self.regions:
                errors.append(f"bad kind new_region needs a region that is not in regions "
                              f"({corrupt.NEW_REGION!r} is)")
        for name in ("dup_fraction", "bad_copy_fraction", "cheater_fraction", "cheat_strength",
                     "avro_damage_fraction"):
            if not 0.0 <= getattr(self, name) <= 1.0:
                errors.append(f"{name} must be in [0, 1]")
        if self.shuffle_window_s < 0:
            errors.append("shuffle_window_s must be >= 0")
        if self.bad_copy_order not in BAD_COPY_ORDERS:
            errors.append(f"bad_copy_order must be one of {list(BAD_COPY_ORDERS)}")
        limit = SHUFFLE_REALTIME_MAX_W * self.assumed_watermark_s
        if self.pace == PACE_REALTIME and self.shuffle_window_s > limit:
            errors.append(f"realtime shuffle_window_s must be <= {SHUFFLE_REALTIME_MAX_W:g} x "
                          f"assumed_watermark_s = {limit:g} s (a wider window can break the "
                          f"band labels; plan section 9)")
        if self.start_time is not None and self.start_time.tzinfo is None:
            errors.append("start_time must include a timezone, e.g. 2026-11-14T12:00:00Z")
        if errors:
            raise ValueError("invalid simulator config: " + "; ".join(errors))

    def enabled_bad_kinds(self) -> tuple[str, ...]:
        """The bad-data kinds in effect (KINDS order); () when bad_fraction is 0."""
        if self.bad_fraction == 0.0:
            return ()
        return corrupt.check_kinds(self.bad_kinds or corrupt.KINDS)

    def lateness(self) -> LatenessConfig:
        """The lateness settings in the form simulator.schedule expects."""
        return LatenessConfig(
            late_fraction=self.late_fraction,
            too_late_share=self.late_too_late_share,
            assumed_watermark_s=self.assumed_watermark_s,
        )

    def mix(self, events: Sequence[GameEvent]) -> MixConfig:
        """The duplicates/shuffle/bad-copy plan for these events (slice 5a). The ids come
        from ids and types only, so they do not depend on where the timeline is placed."""
        bad = frozenset(corrupt.choose(events, self.seed, self.bad_fraction,
                                       self.enabled_bad_kinds()))
        bad |= frozenset(corrupt.choose_avro(events, self.seed, self.avro_damage_fraction,
                                             exclude=bad))
        copies = frozenset(corrupt.choose_bad_copies(events, self.seed, self.bad_copy_fraction,
                                                     exclude=bad))
        return MixConfig(
            dup_fraction=self.dup_fraction,
            dup_window_ms=(round(DUP_REALTIME_MAX_W * self.assumed_watermark_s * 1000)
                           if self.pace == PACE_REALTIME else None),
            shuffle_window_ms=round(self.shuffle_window_s * 1000),
            bad_copy_ids=copies, bad_copy_order=self.bad_copy_order, no_copy_ids=bad)

    def public_dict(self) -> dict[str, Any]:
        """Settings as a JSON-friendly dict (for the run manifest)."""
        out: dict[str, Any] = {}
        for f in dataclasses.fields(self):
            value = getattr(self, f.name)
            if isinstance(value, datetime):
                value = value.isoformat()
            elif isinstance(value, tuple):
                value = list(value)
            out[f.name] = value
        return out


def _coerce(name: str, raw: Any, hint: Any) -> Any:
    """Convert a raw YAML/env/CLI value to the field's declared type."""
    if raw is None:
        return None
    origin = typing.get_origin(hint)
    if origin in (typing.Union, types.UnionType):  # e.g. datetime | None
        non_none = [a for a in typing.get_args(hint) if a is not type(None)]
        return _coerce(name, raw, non_none[0])
    if origin is tuple:
        items = raw.split(",") if isinstance(raw, str) else list(raw)
        return tuple(str(i).strip() for i in items if str(i).strip())
    if hint is bool:
        if isinstance(raw, bool):
            return raw
        s = str(raw).strip().lower()
        if s in {"1", "true", "yes", "on"}:
            return True
        if s in {"0", "false", "no", "off"}:
            return False
        raise ValueError(f"{name}: cannot parse boolean from {raw!r}")
    if hint is datetime:
        if isinstance(raw, datetime):
            return raw
        return datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    if hint in (int, float, str):
        try:
            return hint(raw)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{name}: expected {hint.__name__}, got {raw!r}") from exc
    raise TypeError(f"{name}: unsupported config type {hint!r}")


def load_config(
    yaml_path: str | Path | None = None,
    env: Mapping[str, str] | None = None,
    overrides: Mapping[str, Any] | None = None,
) -> SimulatorConfig:
    """Build a SimulatorConfig from YAML, environment and explicit overrides.

    Args:
        yaml_path: Optional YAML file with field names as keys.
        env: Environment mapping (defaults to os.environ).
        overrides: Highest-priority values, e.g. from CLI flags. None values are ignored.

    Raises:
        ValueError: Unknown keys or invalid values.
    """
    env = os.environ if env is None else env
    hints = typing.get_type_hints(SimulatorConfig)
    names = {f.name for f in dataclasses.fields(SimulatorConfig)}
    raw: dict[str, Any] = {}

    if yaml_path is not None:
        with open(yaml_path, encoding="utf-8") as fh:
            data = yaml.safe_load(fh) or {}
        unknown = set(data) - names
        if unknown:
            raise ValueError(f"unknown config keys in {yaml_path}: {sorted(unknown)}")
        raw.update(data)

    for name in names:
        env_name = _ENV_ALIASES.get(name, f"SIM_{name.upper()}")
        if env_name in env and env[env_name] != "":
            raw[name] = env[env_name]

    for name, value in (overrides or {}).items():
        if name not in names:
            raise ValueError(f"unknown config override: {name}")
        if value is not None:
            raw[name] = value

    values = {name: _coerce(name, value, hints[name]) for name, value in raw.items()}
    return SimulatorConfig(**values)
