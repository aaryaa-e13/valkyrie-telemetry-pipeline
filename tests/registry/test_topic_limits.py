"""The topic refuses a timestamp that would stop Spark's Kafka source for good (D5.7).

The real broker, with the real script of `make up` on a test topic. The first run makes the topic
or finds it from an earlier test; the limit is taken away first, so the script must also give it to
a topic that is there already.
"""

from __future__ import annotations

import subprocess
import time
from pathlib import Path

from confluent_kafka import Producer

SCRIPT = Path(__file__).resolve().parents[2] / "docker" / "kafka" / "create-topics.sh"
TOPIC = "registry-test-limits"
LIMIT = "message.timestamp.before.max.ms"
YEAR = 365 * 86_400_000
SETTINGS = {"BOOTSTRAP_SERVERS": "localhost:9092", "TOPIC_NAME": TOPIC, "TOPIC_PARTITIONS": "1",
            "TOPIC_REPLICATION_FACTOR": "1", "TOPIC_RETENTION_MS": "3600000"}


def in_kafka(*args: str, stdin: str = "") -> str:
    env = [x for k, v in SETTINGS.items() for x in ("-e", f"{k}={v}")]
    done = subprocess.run(["docker", "exec", "-i", *env, "valkyrie-kafka", *args], input=stdin,
                          capture_output=True, text=True, timeout=120, check=False)
    assert done.returncode == 0, done.stdout + done.stderr
    return done.stdout


def answer(timestamp: int) -> str:
    got: list[str] = []
    # Kafka sends the client on to "localhost". Without v4 it may keep trying the IPv6 address.
    p = Producer({"bootstrap.servers": "127.0.0.1:9092", "broker.address.family": "v4",
                  "message.timeout.ms": 30_000})
    p.produce(TOPIC, b"x", timestamp=timestamp,
              on_delivery=lambda e, _: got.append(e.name() if e else "taken"))
    p.flush(35)
    return got[0]


def test_a_time_far_back_is_refused_and_todays_is_taken() -> None:
    script = SCRIPT.read_text(encoding="utf-8")
    in_kafka("sh", "-s", stdin=script)
    in_kafka("/opt/kafka/bin/kafka-configs.sh", "--bootstrap-server", "localhost:9092", "--alter",
             "--entity-type", "topics", "--entity-name", TOPIC, "--delete-config", LIMIT)
    assert answer(-(2**62)) == "taken"                       # so it is the limit that refuses it
    in_kafka("sh", "-s", stdin=script)
    now = int(time.time() * 1000)
    assert [answer(t) for t in (now, now - 9 * YEAR)] == ["taken", "taken"]
    assert [answer(t) for t in (-(2**62), 1, now - 11 * YEAR)] == ["INVALID_TIMESTAMP"] * 3
