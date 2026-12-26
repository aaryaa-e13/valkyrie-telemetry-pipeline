"""Events as Avro messages (Phase 5, D5.3). The numbers come from the registry, the schemas from
git.

An event is written with the schema of its own `schema_version`. Its time is a number of
milliseconds here and a text in JSON; both hold the same instant, because the simulator's times have
whole milliseconds on the wire (events.format_event_time cuts off the rest, and so does this).
"""

from __future__ import annotations

import io
import json
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

import fastavro

from common import avro_wire
from common.registry import Registry
from simulator.events import GameEvent

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class SchemaNotRegistered(Exception):
    """The registry answers, but does not have a schema that this run would send."""


def numbers_from(registry: Registry, topic: str, versions: Iterable[int]) -> dict[int, int]:
    """schema version -> its number in the registry. Asks only; it registers nothing."""
    out: dict[int, int] = {}
    for v in versions:
        found = registry.find(avro_wire.subject(topic), avro_wire.schema_text(v))
        if found is None:
            raise SchemaNotRegistered(
                f"game_event_v{v}.avsc is not registered for topic {topic!r}. Register it "
                "(make registry-up), restart the job so that it knows the number, then send")
        out[v] = found.number
    return out


class Encoder:
    """Writes events with the schemas and numbers it was given."""

    def __init__(self, numbers: Mapping[int, int]) -> None:
        self.numbers = dict(numbers)
        self._schemas = {v: fastavro.parse_schema(json.loads(avro_wire.schema_text(v)))
                         for v in numbers}

    def record(self, event: GameEvent) -> dict[str, Any]:
        since = event.event_time - EPOCH
        return {**event.to_dict(), "event_time": since // timedelta(milliseconds=1)}

    def payload(self, event: GameEvent) -> bytes:
        """The Avro bytes alone, without the header."""
        out = io.BytesIO()
        fastavro.schemaless_writer(out, self._schemas[event.schema_version], self.record(event),
                                   strict=True)
        return out.getvalue()

    def encode(self, event: GameEvent) -> bytes:
        return avro_wire.pack(self.numbers[event.schema_version], self.payload(event))
