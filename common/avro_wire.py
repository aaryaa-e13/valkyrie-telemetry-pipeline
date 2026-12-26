"""How an Avro message lies in Kafka, and which schemas we have (Phase 5, D5.3). No Avro library.

    byte 0       0x00: "this is Avro". A JSON object starts with "{", never with a zero byte, so one
                 topic can hold both, and the first byte tells them apart
    bytes 1-4    the schema's number in the registry, big-endian
    from byte 5  the event in Avro. It does not name its fields: without its schema it is noise

This is the layout that Confluent's and Karapace's tools use too.

The schemas are files in git (common/schemas). The registry gives each one a number; the number is
not in git, because a new registry may give another one. What identifies a schema is therefore its
fingerprint: the hash of its JSON, whatever the spaces and the order of the keys.
"""

from __future__ import annotations

import hashlib
import json
from functools import cache
from pathlib import Path

MAGIC = b"\x00"
HEADER_BYTES = 5
FOLDER = Path(__file__).resolve().parent / "schemas"


def pack(schema_id: int, payload: bytes) -> bytes:
    """The whole Kafka value."""
    return MAGIC + schema_id.to_bytes(4, "big") + payload


def split(value: bytes) -> tuple[int | None, bytes] | None:
    """(schema number, Avro bytes); None if this is no Avro message. The number is None if the
    message ends within its first five bytes."""
    if not value.startswith(MAGIC):
        return None
    if len(value) < HEADER_BYTES:
        return None, b""
    return int.from_bytes(value[1:HEADER_BYTES], "big"), value[HEADER_BYTES:]


def fingerprint(schema: str) -> str:
    """The same for two texts of one schema. ValueError if it is no JSON object."""
    parsed = json.loads(schema)
    if not isinstance(parsed, dict):
        raise ValueError("an event's schema must be a JSON object")
    text = json.dumps(parsed, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode()).hexdigest()


@cache
def versions() -> tuple[int, ...]:
    """The schema versions in git, oldest first."""
    return tuple(sorted(int(f.stem.rsplit("_v", 1)[1]) for f in FOLDER.glob("game_event_v*.avsc")))


@cache
def schema_text(version: int) -> str:
    return (FOLDER / f"game_event_v{version}.avsc").read_text(encoding="utf-8")


def subject(topic: str) -> str:
    """The registry's name for "the values of this topic"."""
    return f"{topic}-value"
