"""The real registry and a real Kafka: `make test-registry` (Phase 5, D5.3, D5.6).

It uses a topic of its own, sends one message per schema version, and reads them back.
"""

from __future__ import annotations

import io
import json
import os
import uuid
from datetime import UTC, datetime

import fastavro
import pytest
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from common import avro_wire
from common.registry import DEFAULT_URL, RULE, Registry, RegistryRefused, register_ours
from simulator.avro_codec import Encoder, numbers_from
from simulator.config import SimulatorConfig
from simulator.events import EventType, format_event_time
from simulator.generator import generate_events
from simulator.producer import EventProducer

TOPIC = "registry-test"
BROKER = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SUBJECT = avro_wire.subject(TOPIC)


@pytest.fixture(scope="module")
def registry() -> Registry:
    r = Registry(os.environ.get("SCHEMA_REGISTRY_URL") or DEFAULT_URL)
    register_ours(r, TOPIC, [1, 2])
    return r


def test_versions_1_and_2_are_accepted_and_come_back_as_in_git(registry: Registry) -> None:
    found = registry.all(SUBJECT)
    assert [f.fingerprint for f in found] == [
        avro_wire.fingerprint(avro_wire.schema_text(v)) for v in (1, 2)]
    assert registry.rule(SUBJECT) == RULE


def test_a_version_3_that_old_readers_cannot_read_is_refused(registry: Registry) -> None:
    """`gold` as text. Neither side could read the other's messages."""
    v3 = json.loads(avro_wire.schema_text(2))
    next(f for f in v3["fields"] if f["name"] == "gold")["type"] = ["null", "string"]
    before = registry.all(SUBJECT)
    with pytest.raises(RegistryRefused) as no:
        registry.register(SUBJECT, json.dumps(v3))
    assert no.value.status == 409
    assert registry.all(SUBJECT) == before and registry.find(SUBJECT, json.dumps(v3)) is None


@pytest.mark.parametrize("version", [1, 2])
def test_one_message_goes_there_and_back(registry: Registry, version: int) -> None:
    admin = AdminClient({"bootstrap.servers": BROKER})
    if TOPIC not in admin.list_topics(timeout=20).topics:
        asked = admin.create_topics([NewTopic(TOPIC, 1, 1)])
        asked[TOPIC].result(timeout=30)
    encoder = Encoder(numbers_from(registry, TOPIC, [version]))
    cfg = SimulatorConfig(seed=uuid.uuid4().int % 2**31, num_matches=1, event_schema=version)
    kill = next(e for e in generate_events(cfg, datetime.now(UTC))
                if e.event_type is EventType.KILL and (version == 1 or e.assists is not None))
    producer = EventProducer(BROKER, TOPIC, "registry-test")
    producer.tracker.offsets_for = frozenset({kill.event_id})
    producer.send(kill, encoder.encode(kill))
    assert producer.flush(20) == 0
    partition, offset = producer.tracker.message_offsets[kill.event_id]

    consumer = Consumer({"bootstrap.servers": BROKER, "group.id": f"registry-test-{uuid.uuid4()}",
                         "enable.auto.commit": False})
    consumer.assign([TopicPartition(TOPIC, partition, offset)])
    message = consumer.poll(20)
    consumer.close()
    assert message is not None and message.error() is None
    number, payload = avro_wire.split(message.value()) or (None, b"")
    writer = next(f.schema for f in registry.all(SUBJECT) if f.number == number)    # as it says
    got = fastavro.schemaless_reader(io.BytesIO(payload),
                                     fastavro.parse_schema(json.loads(writer)), None)
    got["event_time"] = format_event_time(got["event_time"])
    assert json.dumps(got, separators=(",", ":")).encode() == kill.to_json_bytes()
