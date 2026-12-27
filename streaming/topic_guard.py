"""Is this still the topic that the checkpoint was reading? (Phase 4 slice 8b, D4.9)

Standard library only; the JVM is reached through the session the caller passes in.

Bronze's checkpoint knows its topic by name and offsets only, and so does Spark's Kafka
source. If the topic is deleted and created again, its offsets start at 0. Spark notices that
only while the new topic is shorter than the old offsets ("offset was changed", exit 1). Once
it has grown past them, Spark reads on, and the new topic's first messages are skipped without
an error. So the job keeps the topic's Kafka ID (common/topic_id.py) beside the checkpoint, in
`_topic_id.json`, and compares it at every start, before bronze's table is touched:

    file missing         store the ID; this start was not checked (logged)
    same ID              start
    another ID           refuse (BronzeStartupError, exit 2)
    file does not read   refuse; the file is never overwritten
    Kafka silent         try again for up to KAFKA_LIMIT_S, then TopicIdUnavailable (exit 1). A
                         stop request ends the wait after the try in progress (exit 0)

The ID is checked at the start only: a topic that is recreated while the job runs is found at
the job's next start.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from common.topic_id import canonical_topic_id
from streaming.start_guard import BronzeStartupError

log = logging.getLogger("streaming.topic_guard")

FILE_NAME = "_topic_id.json"
# A stop request waits for the start-up step in progress, and Docker kills the job 60 s after
# asking it to stop (D4.3). So the wait is bounded, and it looks for a stop between tries.
KAFKA_LIMIT_S = 30.0
TRY_S = 5.0
PAUSE_S = 1.0
# TEST ONLY (e2e/smoke_recreate.py): "1" lets a recreated topic through. No compose file may
# mention it (`make faults-config-check`), and it works for checkpoints under SCRATCH_ROOT only.
CHECK_OFF_VAR = "VALKYRIE_FAULT_TOPIC_ID_CHECK_OFF"
SCRATCH_ROOT = "/data/scratch/"


class TopicReadError(Exception):
    """One try to read the topic's ID failed; the next may work."""


class TopicIdUnavailable(RuntimeError):
    """Kafka did not give the topic's ID in time (exit 1, not a refusal: start again)."""


class StopDuringWait(Exception):
    """A stop request ended the wait for Kafka or the registry: nothing was written (exit 0)."""


def wait_for_topic_id(read: Callable[[float], str], should_stop: Callable[[], bool], *,
                      limit_s: float = KAFKA_LIMIT_S, try_s: float = TRY_S,
                      pause_s: float = PAUSE_S, clock: Callable[[], float] = time.monotonic,
                      sleep: Callable[[float], None] = time.sleep) -> str:
    """The topic's ID, trying again while Kafka does not give it.

    `read(timeout_s)` is one try and raises TopicReadError. No try starts after `limit_s`, and
    none may run past it.

    Raises:
        StopDuringWait: a stop was requested while Kafka did not answer.
        TopicIdUnavailable: `limit_s` passed.
    """
    start, tries = clock(), 0
    while True:
        tries += 1
        try:
            topic_id = read(max(0.5, min(try_s, start + limit_s - clock())))
        except TopicReadError as exc:
            waited = clock() - start
            if should_stop():
                raise StopDuringWait(f"after {waited:.1f} s and {tries} tries") from exc
            if waited + pause_s >= limit_s:
                raise TopicIdUnavailable(
                    f"Kafka did not give the topic's ID within {limit_s:.0f} s ({tries} tries); "
                    f"nothing was written, start the job again once Kafka answers. Last error: "
                    f"{exc}") from exc
            if tries == 1:
                log.warning("Kafka did not give the topic's ID; trying again", extra={"fields": {
                    "limit_s": limit_s, "error": str(exc)}})
            sleep(pause_s)
            if should_stop():
                raise StopDuringWait(
                    f"after {clock() - start:.1f} s and {tries} tries") from exc
        else:
            if tries > 1:
                log.info("Kafka gave the topic's ID", extra={"fields": {
                    "tries": tries, "waited_s": round(clock() - start, 1)}})
            return topic_id


def read_stored(path: Path) -> str | None:
    """The ID kept beside the checkpoint; None if there is no file.

    Raises:
        ValueError: there is a file, but no ID can be read from it.
    """
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    except (OSError, UnicodeDecodeError) as exc:
        raise ValueError(repr(exc)) from exc
    data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError(f"expected a JSON object, got {type(data).__name__}")
    return canonical_topic_id(data.get("topic_id"))


def store(path: Path, topic: str, topic_id: str) -> None:
    """Write the file whole or not at all (temp file, then rename)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".tmp_topic_id_", suffix=".json")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump({"topic": topic, "topic_id": topic_id,
                       "stored_at": datetime.now(UTC).isoformat(timespec="seconds")}, fh)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def recreated_message(topic: str, stored: str, now: str, path: Path) -> str:
    """Why the job refuses, and what to do next."""
    return (
        f"Kafka topic {topic!r} is not the topic this checkpoint was reading: its ID is {now}, "
        f"{path} says {stored}. The topic was deleted and created again (or the job was pointed "
        "at another Kafka). The checkpoint's offsets belong to the old topic: reading on could "
        "skip the new topic's first messages without an error. Nothing was written. "
        "WHAT TO DO NEXT: (1) stop everything that sends to this topic; (2) if Kafka's old data "
        "can be restored, restore it: the old ID comes back and the job starts as before; (3) if "
        "not, move bronze's checkpoint aside (do not delete it), create a topic with a NEW name, "
        "start once with that TOPIC_NAME and BRONZE_ALLOW_REBUILD=1, and send the new messages "
        "there again. Not the same name: bronze would then hold two messages for one offset. "
        f"Do not delete {FILE_NAME} to get past this check. Steps and limits: docs/DECISIONS.md "
        "D4.9 (this recovery has not been tested).")


def unreadable_message(topic: str, why: str, path: Path) -> str:
    return (
        f"{path} holds the ID of the Kafka topic this checkpoint was reading, and it does not "
        f"read ({why}). Without it the job cannot tell whether {topic!r} was deleted and created "
        "again. It is never overwritten. Nothing was written. WHAT TO DO NEXT: compare the "
        "topic's ID now (`make describe-topic`, TopicId) with `topic_id` in the newest manifest "
        "whose run is in the lake, or restore the file from a backup. Only if they are equal, "
        "move the file aside: the next start then stores the ID again, unchecked "
        "(docs/DECISIONS.md D4.9).")


def check_topic_id(checkpoint_path: str | Path, topic: str, read: Callable[[float], str],
                   should_stop: Callable[[], bool], *, resuming: bool, check_off: bool = False,
                   scratch_root: str = SCRATCH_ROOT, **wait: Any) -> str:
    """Compare the topic's ID with the one kept beside the checkpoint (module docstring).

    `resuming`: the checkpoint has batches already, so a missing file means "not checked".
    `check_off`: the test-only switch; refused for a checkpoint outside `scratch_root`.

    Returns:
        The ID this checkpoint is bound to: the stored one, which also goes to the status file.
        (With `check_off` it can differ from the topic's ID now.)

    Raises:
        BronzeStartupError, TopicIdUnavailable, StopDuringWait.
    """
    if check_off and not os.path.normpath(checkpoint_path).startswith(scratch_root):
        raise BronzeStartupError(
            f"{CHECK_OFF_VAR} is set, but the checkpoint {checkpoint_path} is not under "
            f"{scratch_root}: the topic-ID check can be turned off on a scratch lake only")
    path = Path(checkpoint_path) / FILE_NAME
    try:
        stored = read_stored(path)
    except ValueError as exc:
        raise BronzeStartupError(unreadable_message(topic, str(exc), path)) from exc
    now = wait_for_topic_id(read, should_stop, **wait)
    fields = {"topic": topic, "topic_id": now, "file": str(path)}
    if stored is None:
        store(path, topic, now)
        if resuming:
            log.warning("topic ID stored; THIS START WAS NOT CHECKED: the checkpoint has batches "
                        "but no stored ID", extra={"fields": fields})
        else:
            log.info("topic ID stored with a new checkpoint", extra={"fields": fields})
        return now
    if stored == now:
        log.info("topic ID checked: the same topic", extra={"fields": fields})
        return stored
    if not check_off:
        raise BronzeStartupError(recreated_message(topic, stored, now, path))
    log.warning("TEST ONLY: the topic was recreated, and the check is off", extra={"fields": {
        **fields, "stored_topic_id": stored}})
    return stored


def read_from_kafka(spark: Any, bootstrap_servers: str, topic: str, timeout_s: float) -> str:
    """One try: the topic's ID now, from the Java AdminClient of the job's own JVM (the
    kafka-clients jar that Spark's Kafka source uses).

    Raises:
        TopicReadError: Kafka did not answer in `timeout_s`, or does not know the topic.
    """
    from py4j.protocol import Py4JJavaError

    jvm = spark.sparkContext._jvm
    ms = str(max(1, round(timeout_s * 1000)))
    props = jvm.java.util.HashMap()
    for key, value in (("bootstrap.servers", bootstrap_servers), ("request.timeout.ms", ms),
                       ("default.api.timeout.ms", ms)):
        props.put(key, value)
    names = jvm.java.util.ArrayList()
    names.add(topic)
    admin = None
    try:
        admin = jvm.org.apache.kafka.clients.admin.AdminClient.create(props)
        found = admin.describeTopics(names).allTopicNames().get().get(topic)
        return canonical_topic_id(found.topicId().toString())
    except Py4JJavaError as exc:
        cause = exc.java_exception.getCause()
        raise TopicReadError((cause or exc.java_exception).toString()[:300]) from exc
    except ValueError as exc:
        raise TopicReadError(str(exc)) from exc
    finally:
        if admin is not None:
            admin.close(jvm.java.time.Duration.ofSeconds(1))
