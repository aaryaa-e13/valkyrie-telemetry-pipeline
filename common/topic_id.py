"""One spelling for Kafka topic IDs (standard library only; Phase 4 slice 8b, D4.9).

Kafka gives a topic a new UUID each time it is created, so a topic that was deleted and
created again under the same name has another ID. The 16 bytes are printed in two ways:
    Kafka's own tools and the Java client   F_rleh6QQ-G9C3_3-lxn9w    (base64url)
    confluent-kafka (the simulator)         F/rleh6QQ+G9C3/3+lxn9w    (base64)
Both are the same ID. Everything VALKYRIE stores or compares goes through
`canonical_topic_id`, which gives Kafka's own spelling.
"""

from __future__ import annotations

import base64
import re

_SHAPE = re.compile(r"[A-Za-z0-9_-]{22}")


def canonical_topic_id(raw: object) -> str:
    """The ID in Kafka's own spelling.

    Raises:
        ValueError: not a topic ID, or the all-zero ID, which means "no ID" in Kafka.
    """
    text = raw.rstrip("=").replace("+", "-").replace("/", "_") if isinstance(raw, str) else ""
    if not _SHAPE.fullmatch(text):
        raise ValueError(f"not a Kafka topic ID: {raw!r}")
    data = base64.urlsafe_b64decode(text + "==")
    if data == bytes(16):
        raise ValueError(f"Kafka gave no topic ID: {raw!r} is all zeros")
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")
