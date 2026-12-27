"""Which schema does a number mean? The job's own copy of the registry (Phase 5, D5.4).

Standard library only.

An Avro message names its schema by a number, and only the registry knows the numbers. The job asks
it once, at every start, and keeps the answer beside bronze's checkpoint in `_schemas.json`:

    a new number                     goes into the file, with the time
    a known number, same schema      nothing to do
    a known number, ANOTHER schema   refuse (BronzeStartupError, exit 2). The registry lost its
                                     memory and counts again: messages would be decoded wrongly
    a schema that makes no event     left out (ERROR): its messages become dead letters
    no answer, schemas in the file   go on with the file (WARNING): the registry may be off
    no answer, none in the file      ask again for REGISTRY_LIMIT_S, then refuse: a job that knows
                                     no schema makes a dead letter of every Avro message
    no address (SCHEMA_REGISTRY_URL)  nobody to ask: a topic with JSON only
    the file does not read           refuse; the file is never overwritten

`ask` writes nothing, `learn` keeps the answer. Between the two the job compares the topic's ID
(streaming/bronze.py), so a start that `ask` refuses has written nothing at all.

A number that is not in the file makes its messages dead letters, `unknown_schema_id`. Bronze keeps
their bytes, so once the job has started again and knows the number, a replay heals them
(streaming/replay.py). The order that avoids it: register, restart the job, then send.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
import time
from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from common import avro_wire
from common.registry import Registered, Registry, RegistryRefused, RegistryUnavailable
from streaming.start_guard import BronzeStartupError
from streaming.topic_guard import StopDuringWait

log = logging.getLogger("streaming.known_schemas")

FILE_NAME = "_schemas.json"
# As long as the wait for Kafka (topic_guard.KAFKA_LIMIT_S), and like there a stop request is seen
# between two tries.
REGISTRY_LIMIT_S = 30.0
PAUSE_S = 1.0
NO_ANSWER = (RegistryUnavailable, RegistryRefused, ValueError, KeyError, TypeError)
PRIMITIVES = frozenset({"null", "boolean", "int", "long", "float", "double", "string"})


@dataclass(frozen=True)
class Known:
    """One schema that the job can read."""

    number: int
    fingerprint: str
    schema: str
    since: str                    # when the job learned it; ISO time, UTC


def unreadable_because(schema: str) -> str | None:
    """Why the job cannot turn this schema's messages into events; None if it can.

    Every field that we know must have our type, or bronze's columns would not fit. The fields that
    every event has must be there. More fields are fine, if JSON can say them.
    """
    ours: dict[str, Any] = {}
    for v in avro_wire.versions():
        ours |= {f["name"]: f for f in json.loads(avro_wire.schema_text(v))["fields"]}
    try:
        data = json.loads(schema)
        if data["type"] != "record":
            return "it is no record"
        fields = {f["name"]: f for f in data["fields"]}
        types = {n: f["type"] if isinstance(f["type"], list) else [f["type"]]
                 for n, f in fields.items()}
    except (ValueError, KeyError, TypeError) as exc:
        return f"it is not understood ({exc!r})"
    for name, f in ours.items():
        if name not in fields:
            if "default" not in f:
                return f"{name} is missing"
        elif fields[name]["type"] != f["type"]:
            return f"{name} has another type"
    for name in sorted(set(fields) - set(ours)):
        if not all(isinstance(t, str) and t in PRIMITIVES for t in types[name]):
            return f"{name} has a type that this job does not know"
    return None


def load(checkpoint_path: str | Path) -> dict[int, Known]:
    """The file's schemas by number; {} if there is no file.

    Raises:
        BronzeStartupError: there is a file, but it does not read or contradicts itself.
    """
    path = Path(checkpoint_path) / FILE_NAME
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return {}
    except (OSError, UnicodeDecodeError) as exc:
        raise BronzeStartupError(_unreadable(path, repr(exc))) from exc
    try:
        found = [Known(int(s["number"]), str(s["fingerprint"]), str(s["schema"]), str(s["since"]))
                 for s in json.loads(text)["schemas"]]
        for k in found:
            if avro_wire.fingerprint(k.schema) != k.fingerprint:
                raise ValueError(f"number {k.number}: schema and fingerprint do not match")
            if datetime.fromisoformat(k.since).tzinfo is None:
                raise ValueError(f"number {k.number}: a time without a zone")
        if len({k.number for k in found}) != len(found):
            raise ValueError("a number stands there twice")
    except (ValueError, KeyError, TypeError) as exc:
        raise BronzeStartupError(_unreadable(path, repr(exc))) from exc
    return {k.number: k for k in found}


def _unreadable(path: Path, why: str) -> str:
    return (f"{path} says which schema each number in an Avro message means, and it does not read "
            f"({why}). It is never overwritten. Nothing was written. WHAT TO DO NEXT: restore the "
            "file from a backup of the checkpoint. Only if there is none, and the registry never "
            "lost its topic, move the file aside: the next start asks the registry for all of it "
            "(docs/DECISIONS.md D5.4).")


def _changed(path: Path, subject: str, known: Known, now: Registered) -> str:
    return (f"number {now.number} means another schema now than {path} says (since {known.since}, "
            f"fingerprint {known.fingerprint[:12]}; the registry's {subject!r} has another one). "
            "The registry lost its memory and counts again from 1, or this is another registry. "
            "Reading on would decode messages with the wrong schema. Nothing was written. WHAT TO "
            "DO NEXT: (1) stop everything that sends; (2) restore the registry's topic, or start "
            "an empty one and register the schemas in the first order (make registry-up does), "
            "so that every number means the same again; (3) start the job. Messages that were sent "
            "in between with a wrong number keep it: verify names them. docs/DECISIONS.md D5.4.")


def merge(known: dict[int, Known], answer: Iterable[Registered], path: Path, subject: str,
          now: datetime) -> tuple[dict[int, Known], dict[int, str]]:
    """The file's schemas plus the registry's new ones, and what was left out, with the reason.

    Raises:
        BronzeStartupError: a known number means another schema now.
    """
    out, left_out = dict(known), {}
    for r in answer:
        why = unreadable_because(r.schema)
        if r.number in known:
            if why or known[r.number].fingerprint != r.fingerprint:
                raise BronzeStartupError(_changed(path, subject, known[r.number], r))
        elif why:
            left_out[r.number] = why
        else:
            out[r.number] = Known(r.number, r.fingerprint, r.schema,
                                  now.isoformat(timespec="milliseconds"))
    return out, left_out


def store(path: Path, subject: str, known: dict[int, Known]) -> None:
    """The file whole or not at all (temp file, then rename)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".tmp_schemas_", suffix=".json")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump({"subject": subject,
                       "schemas": [asdict(known[n]) for n in sorted(known)]}, fh, indent=1)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def _knows_nothing(path: Path, url: str, topic: str, limit_s: float, tries: int,
                   why: str) -> str:
    other = "" if topic == "game-events" else f" TOPIC={topic}"
    return (f"the schema registry at {url} gave no answer within {limit_s:.0f} s ({tries} tries), "
            f"and {path} holds no schema yet. Without one this job would make a dead letter of "
            "every Avro message (unknown_schema_id). Nothing was written. WHAT TO DO NEXT: (1) "
            f"start the registry with our schemas: make registry-up{other}; (2) start the job "
            "again. If the topic holds JSON only, the job needs no registry: start it with "
            "SIM_MESSAGE_FORMAT=json in front of make (an empty SCHEMA_REGISTRY_URL for the job). "
            f"Last error: {why[:300]}. docs/DECISIONS.md D5.4.")


def ask(checkpoint_path: str | Path, topic: str, registry: Registry | None,
        should_stop: Callable[[], bool] = lambda: False, *, limit_s: float = REGISTRY_LIMIT_S,
        pause_s: float = PAUSE_S, clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep) -> list[Registered] | None:
    """The registry's schemas; None: nobody to ask, or no answer while the file has some.

    Writes nothing. No try starts after `limit_s`.

    Raises:
        BronzeStartupError: no answer in time and no schema in the file, or the file does not read.
        StopDuringWait: a stop was requested while the registry gave no answer.
    """
    path, subject = Path(checkpoint_path) / FILE_NAME, avro_wire.subject(topic)
    known = load(checkpoint_path)
    fields: dict[str, Any] = {"subject": subject, "file": str(path), "known": sorted(known)}
    if registry is None:
        log.info("no schema registry is configured", extra={"fields": fields})
        return None
    start, tries = clock(), 0
    while True:
        tries += 1
        try:
            answer = registry.all(subject)
        except NO_ANSWER as exc:
            fields |= {"url": registry.url, "error": str(exc)[:300]}
            if known:
                log.warning("the schema registry gave no answer: going on with the schemas of the "
                            "last start. A number that is new since then becomes a dead letter",
                            extra={"fields": fields})
                return None
            waited = clock() - start
            if should_stop():
                raise StopDuringWait(f"after {waited:.1f} s and {tries} tries of the schema "
                                     "registry") from exc
            if waited + pause_s >= limit_s:
                raise BronzeStartupError(_knows_nothing(
                    path, registry.url, topic, limit_s, tries, str(exc))) from exc
            if tries == 1:
                log.warning("the schema registry gave no answer, and this job knows no schema yet: "
                            "asking again", extra={"fields": {**fields, "limit_s": limit_s}})
        else:
            if tries > 1:
                log.info("the schema registry answers", extra={"fields": {
                    "tries": tries, "waited_s": round(clock() - start, 1)}})
            return answer
        sleep(pause_s)
        if should_stop():
            raise StopDuringWait(f"after {clock() - start:.1f} s and {tries} tries of the schema "
                                 "registry")


def learn(checkpoint_path: str | Path, topic: str, answer: list[Registered] | None,
          now: datetime | None = None) -> dict[int, Known]:
    """Compare the answer of `ask` with the file, keep what is new. Returns what the job knows."""
    path, subject = Path(checkpoint_path) / FILE_NAME, avro_wire.subject(topic)
    known = load(checkpoint_path)
    if answer is None:
        return known
    fields: dict[str, Any] = {"subject": subject, "file": str(path)}
    out, left_out = merge(known, answer, path, subject, now or datetime.now(UTC))
    if left_out:
        log.error("schemas left out: this job cannot read them, their messages become dead letters",
                  extra={"fields": {**fields, "known": sorted(known), "left_out": left_out}})
    if out != known:
        store(path, subject, out)
    log.info("schemas checked", extra={"fields": {
        **fields, "known": sorted(out), "new": sorted(set(out) - set(known)),
        "registry_has": sorted(r.number for r in answer)}})
    return out
