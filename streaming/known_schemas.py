"""Which schema does a number mean? The job's own copy of the registry (Phase 5, D5.4).

Standard library only.

An Avro message names its schema by a number, and only the registry knows the numbers. The job asks
it once, at every start, and keeps the answer beside bronze's checkpoint in `_schemas.json`:

    a new number                     goes into the file, with the time
    a known number, same schema      nothing to do
    a known number, ANOTHER schema   refuse (BronzeStartupError, exit 2). The registry lost its
                                     memory and counts again: messages would be decoded wrongly
    a schema that makes no event     left out (ERROR): its messages become dead letters
    no answer                        go on with the file (WARNING): the registry may be off
    the file does not read           refuse; the file is never overwritten

A number that is not in the file makes its messages dead letters, `unknown_schema_id`. Bronze keeps
their bytes, so once the job has started again and knows the number, a replay heals them
(streaming/replay.py). The order that avoids it: register, restart the job, then send.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
from collections.abc import Iterable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from common import avro_wire
from common.registry import Registered, Registry, RegistryRefused, RegistryUnavailable
from streaming.start_guard import BronzeStartupError

log = logging.getLogger("streaming.known_schemas")

FILE_NAME = "_schemas.json"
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


def at_start(checkpoint_path: str | Path, topic: str, registry: Registry | None,
             now: datetime | None = None) -> dict[int, Known]:
    """Ask the registry, compare, keep (module docstring). `registry` None: nobody to ask."""
    path, subject = Path(checkpoint_path) / FILE_NAME, avro_wire.subject(topic)
    known = load(checkpoint_path)
    fields: dict[str, Any] = {"subject": subject, "file": str(path), "known": sorted(known)}
    if registry is None:
        log.info("no schema registry is configured", extra={"fields": fields})
        return known
    try:
        answer = registry.all(subject)
    except (RegistryUnavailable, RegistryRefused, ValueError, KeyError, TypeError) as exc:
        log.warning("the schema registry gave no answer: going on with the schemas of the last "
                    "start. A number that is new since then becomes a dead letter", extra={
                        "fields": {**fields, "url": registry.url, "error": str(exc)[:300]}})
        return known
    out, left_out = merge(known, answer, path, subject, now or datetime.now(UTC))
    if left_out:
        log.error("schemas left out: this job cannot read them, their messages become dead letters",
                  extra={"fields": {**fields, "left_out": left_out}})
    if out != known:
        store(path, subject, out)
    log.info("schemas checked", extra={"fields": {
        **fields, "known": sorted(out), "new": sorted(set(out) - set(known)),
        "registry_has": sorted(r.number for r in answer)}})
    return out
