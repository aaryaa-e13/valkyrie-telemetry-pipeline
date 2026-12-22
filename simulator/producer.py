"""Kafka producer wrapper with delivery tracking.

Key settings and why:
    acks=all              The broker confirms only after the write is on all in-sync
                          replicas (with RF=1 that is just the leader).
    enable.idempotence    The broker discards duplicates caused by the producer's own
                          internal retries (per partition, per producer session). It
                          does NOT stop duplicates from re-running the simulator.
    partitioner=murmur2_random
                          Same key->partition hashing as the Java client. librdkafka's
                          default (consistent_random, CRC32) would put the same key on a
                          different partition than a Java producer would.

Sending is asynchronous: `produce()` only queues the message. The broker's
answer arrives later via the delivery callback, which runs inside
`poll()`/`flush()`.
"""

from __future__ import annotations

import functools
import logging
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any

from confluent_kafka import KafkaError, KafkaException, Message, Producer, TopicCollection
from confluent_kafka.admin import AdminClient

from common.topic_id import canonical_topic_id
from simulator.events import GameEvent

log = logging.getLogger(__name__)


@dataclass
class PartitionOffsets:
    """Offset range of this run's acknowledged messages in one partition."""

    min: int
    max: int
    count: int = 1

    def add(self, offset: int) -> None:
        self.min = min(self.min, offset)
        self.max = max(self.max, offset)
        self.count += 1


@dataclass
class DeliveryTracker:
    """Records the broker's verdict for every message (fed by delivery callbacks)."""

    delivered_ids: list[str] = field(default_factory=list)
    failed_ids: list[str] = field(default_factory=list)
    partitions_by_match: dict[str, set[int]] = field(default_factory=lambda: defaultdict(set))
    # partition -> offset range of acknowledged messages. Lets tests know exactly
    # which offsets a consumer (Spark) must have processed to have seen this run.
    offsets_by_partition: dict[int, PartitionOffsets] = field(default_factory=dict)
    # Bad-data mode (manifest v4): the exact (partition, offset) of each acknowledged
    # message whose id is in `offsets_for`. Only the bad events are tracked, so this
    # stays small at 50M events.
    offsets_for: frozenset[str] = frozenset()
    message_offsets: dict[str, tuple[int, int]] = field(default_factory=dict)
    # Slice 5a (manifest v5): extra messages, by copy kind ("dup", "bad_copy"). They are
    # never in delivered_ids / failed_ids (those mean the original send), but every
    # acknowledged copy is in offsets_by_partition (it is one of the run's messages).
    copies_delivered: dict[str, list[str]] = field(default_factory=lambda: defaultdict(list))
    copies_failed: dict[str, list[str]] = field(default_factory=lambda: defaultdict(list))
    copy_offsets: dict[str, tuple[int, int]] = field(default_factory=dict)   # bad copies

    @property
    def messages_delivered(self) -> int:
        """Every acknowledged message: originals and copies."""
        return len(self.delivered_ids) + sum(len(v) for v in self.copies_delivered.values())

    def _record_offset(self, partition: int, offset: int) -> None:
        current = self.offsets_by_partition.get(partition)
        if current is None:
            self.offsets_by_partition[partition] = PartitionOffsets(offset, offset)
        else:
            current.add(offset)

    def on_delivery(
        self, event_id: str, match_id: str, err: KafkaError | None, msg: Message | None,
        copy: str | None = None,
    ) -> None:
        """Delivery callback. Called once per message by librdkafka. `copy`: None for
        the original send, else the copy kind (slice 5a)."""
        if err is not None:
            (self.failed_ids if copy is None else self.copies_failed[copy]).append(event_id)
            log.error(
                "delivery failed",
                extra={"fields": {
                    "event_id": event_id, "match_id": match_id, "copy": copy,
                    "error": str(err), "retriable": err.retriable(),
                }},
            )
            return
        assert msg is not None
        if copy is None:
            self.delivered_ids.append(event_id)
            if event_id in self.offsets_for:
                self.message_offsets[event_id] = (msg.partition(), msg.offset())
        else:
            self.copies_delivered[copy].append(event_id)
            if copy == "bad_copy":
                self.copy_offsets[event_id] = (msg.partition(), msg.offset())
        self.partitions_by_match[match_id].add(msg.partition())
        self._record_offset(msg.partition(), msg.offset())
        log.debug(
            "delivered",
            extra={"fields": {
                "event_id": event_id, "match_id": match_id, "copy": copy,
                "partition": msg.partition(), "offset": msg.offset(),
            }},
        )


class EventProducer:
    """Sends GameEvents to one Kafka topic, keyed by match_id."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        client_id: str,
        extra_config: dict[str, Any] | None = None,
    ) -> None:
        conf: dict[str, Any] = {
            "bootstrap.servers": bootstrap_servers,
            "client.id": client_id,
            "acks": "all",
            "enable.idempotence": True,
            "partitioner": "murmur2_random",
            "linger.ms": 20,               # wait up to 20 ms to batch messages
            "compression.type": "lz4",
            "delivery.timeout.ms": 120_000,  # give up on a message after 2 min
            "logger": logging.getLogger("librdkafka"),
        }
        conf.update(extra_config or {})
        self.topic = topic
        self.tracker = DeliveryTracker()
        self._admin_conf = {k: conf[k] for k in ("bootstrap.servers", "client.id", "logger")}
        self._producer = Producer(conf)

    def check_topic(self, timeout_s: float = 10.0) -> int:
        """Fail fast if the broker is unreachable or the topic is missing.

        Returns:
            The topic's partition count.

        Raises:
            RuntimeError: Broker unreachable or topic missing.
        """
        try:
            metadata = self._producer.list_topics(topic=self.topic, timeout=timeout_s)
        except KafkaException as exc:
            raise RuntimeError(f"cannot reach Kafka: {exc}") from exc
        topic_md = metadata.topics.get(self.topic)
        if topic_md is None or topic_md.error is not None:
            reason = topic_md.error if topic_md is not None else "not found"
            raise RuntimeError(f"topic {self.topic!r} unavailable: {reason}")
        return len(topic_md.partitions)

    def topic_id(self, timeout_s: float = 10.0) -> str:
        """The ID Kafka gave this topic when it was created, in Kafka's own spelling. A topic
        that was deleted and created again has another one (manifest v6, D4.9).

        Raises:
            RuntimeError: Kafka did not give a usable ID.
        """
        admin = AdminClient(self._admin_conf)     # held until the answer is read: a client
        try:                                      # that is garbage-collected drops its requests
            answer = admin.describe_topics(
                TopicCollection([self.topic]), request_timeout=timeout_s)[self.topic]
            return canonical_topic_id(str(answer.result(timeout=timeout_s + 5).topic_id))
        except (KafkaException, TimeoutError, ValueError) as exc:
            raise RuntimeError(f"cannot read the ID of topic {self.topic!r}: {exc}") from exc

    def send(self, event: GameEvent, value: bytes | None = None,
             copy: str | None = None) -> None:
        """Queue one event. Blocks briefly (serving callbacks) if the local queue is full.

        `value`: the bytes to send instead of the event's JSON (bad-data mode). The key
        stays the event's match_id, so partitioning does not change. The delivery
        callback gets the event's logical id either way. `copy`: None for the original
        send, "dup" or "bad_copy" for an extra message (slice 5a; tracked apart).
        """
        callback = functools.partial(self.tracker.on_delivery, event.event_id, event.match_id,
                                     copy=copy)
        payload = event.to_json_bytes() if value is None else value
        while True:
            try:
                self._producer.produce(
                    self.topic, key=event.key, value=payload, on_delivery=callback
                )
                break
            except BufferError:
                # Local queue full: let librdkafka send some messages, then retry.
                self._producer.poll(0.5)
        self._producer.poll(0)  # serve delivery callbacks that are ready

    def poll(self, timeout_s: float) -> None:
        """Wait up to `timeout_s` while serving delivery callbacks.

        Used by realtime pacing instead of `time.sleep`, so broker answers keep
        being processed while the simulator waits for the next event's send time.
        It may return early (when a callback was served); callers re-check the clock.
        """
        self._producer.poll(max(0.0, timeout_s))

    def flush(self, timeout_s: float) -> int:
        """Wait for outstanding messages. Returns how many are still undelivered."""
        return self._producer.flush(timeout_s)
