"""Verify's own reader of Avro messages (Phase 5, D5.4). It never uses Spark's.

It imports nothing from the job and decodes with another library (fastavro). Which schema a number
means it reads from the job's file beside bronze's checkpoint, because the registry may be off or
may have lost its memory by now; the run's own number is compared with the manifest's fingerprint.

An event is right here if the bytes give exactly one event of the schema and that event, written
again, gives the same bytes: the same rule as the job's (streaming/bronze.py `decode`), said again.
"""

from __future__ import annotations

import io
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from common import avro_wire
from common.manifest_reader import Wire

FILE_NAME = "_schemas.json"
UNKNOWN, BAD = "unknown_schema_id", "bad_avro"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
FIRST_MS = (datetime.min.replace(tzinfo=UTC) - EPOCH) // timedelta(milliseconds=1)
LAST_MS = (datetime.max.replace(tzinfo=UTC) - EPOCH) // timedelta(milliseconds=1)
INT_BITS = {"int": 31, "long": 63}


@dataclass(frozen=True)
class Read:
    """What one Avro message says."""

    number: int | None
    event: dict[str, Any] | None = None      # as the JSON text would say it
    error: str | None = None
    known_since: datetime | None = None      # when the job learned the number

    @property
    def text(self) -> str | None:
        return None if self.event is None else json.dumps(self.event, ensure_ascii=False)


def _plain(schema: dict[str, Any]) -> dict[str, Any]:
    """The schema with the event's time as a bare number (a datetime ends in the year 9999)."""
    fields = [{**f, "type": f["type"]["type"]} if isinstance(f["type"], dict) else f
              for f in schema["fields"]]
    return {**schema, "fields": fields}


def _kinds(field: Mapping[str, Any]) -> list[str]:
    return field["type"] if isinstance(field["type"], list) else [field["type"]]


class Reader:
    """Decodes with the schemas that the job knows. `known`: number -> (schema, since)."""

    def __init__(self, known: Mapping[int, tuple[str, datetime]]) -> None:
        import fastavro

        self._fastavro = fastavro
        self.since = {n: since for n, (_, since) in known.items()}
        self.fingerprints = {n: avro_wire.fingerprint(s) for n, (s, _) in known.items()}
        self._fields = {n: _plain(json.loads(s))["fields"] for n, (s, _) in known.items()}
        self._schemas = {n: fastavro.parse_schema(_plain(json.loads(s)))
                         for n, (s, _) in known.items()}

    @classmethod
    def beside(cls, checkpoint: str | Path) -> Reader:
        """The job's file beside bronze's checkpoint; no file: no number is known."""
        path = Path(checkpoint) / FILE_NAME
        rows = json.loads(path.read_text(encoding="utf-8"))["schemas"] if path.exists() else []
        return cls({int(r["number"]): (r["schema"], datetime.fromisoformat(r["since"]))
                    for r in rows})

    def read(self, value: bytes) -> Read:
        """One Kafka value that begins with a zero byte."""
        parts = avro_wire.split(bytes(value))
        if parts is None:
            raise ValueError("this is no Avro message")
        number, body = parts
        if number is None or number not in self._schemas:
            return Read(number, error=UNKNOWN)
        since, schema = self.since[number], self._schemas[number]
        try:
            source, again = io.BytesIO(body), io.BytesIO()
            event = self._fastavro.schemaless_reader(source, schema)
            self._fastavro.schemaless_writer(again, schema, event)
            good = again.getvalue() == body and all(
                self._fits(event[f["name"]], _kinds(f)) for f in self._fields[number])
        except Exception:  # noqa: BLE001 (noise can break the library in any way: bad_avro)
            good = False
        ms = event["event_time"] if good else 0
        if not good or abs(ms) > (2**63 - 1) // 1000:       # Spark keeps microseconds
            return Read(number, error=BAD, known_since=since)
        time = str(ms)                                      # no such year: no reader takes it
        if FIRST_MS <= ms <= LAST_MS:
            time = f"{EPOCH + timedelta(milliseconds=ms):%Y-%m-%dT%H:%M:%S}.{ms % 1000:03d}Z"
            time = time.rjust(24, "0")                      # strftime writes the year 7 as "7"
        return Read(number, {**event, "event_time": time}, known_since=since)

    @staticmethod
    def _fits(value: Any, kinds: list[str]) -> bool:
        if value is None or isinstance(value, bool | str | float | bytes):
            return True
        bits = max((INT_BITS.get(k, 0) for k in kinds), default=0)
        return -(2**bits) <= value < 2**bits

    def judge(self, value: bytes, ingest_time: datetime | None, job_text: str | None,
              job_error: str | None) -> tuple[Read, str | None]:
        """(what the bytes say now, what is wrong with the job's reading or None).

        The job may have read a message before it knew the number: that is right as long as the
        number is unknown still, or was learned after the message came in.
        """
        mine = self.read(value)
        if job_error == UNKNOWN:
            late = (mine.known_since is None or ingest_time is None
                    or ingest_time < mine.known_since)
            return mine, None if late else (
                f"number {mine.number} was known since {mine.known_since}, the job says {UNKNOWN}")
        if mine.error != job_error:
            return mine, f"the bytes say {mine.error or 'an event'}, the job {job_error}"
        theirs = None if job_text is None else json.loads(job_text)
        if theirs != mine.event:
            return mine, f"the bytes say {mine.text}, the job {job_text}"
        return mine, None


# --- R16: the run's bytes, and what the job made of them ----------------------------------------


@dataclass(frozen=True)
class Row:
    """One bronze row of the run."""

    where: str                         # <topic>/<partition>/<offset>
    raw_bytes: bytes | None
    raw_value: str | None
    decode_error: str | None
    ingest_time: datetime | None
    planted: bool                      # the manifest lists this message as damaged


def r16(wire: Wire | None, reader: Reader, rows: Iterable[Row],
        assists: Mapping[str, int | None]) -> dict[str, Any]:
    """R16 (Phase 5). For a run whose manifest says how its messages lay in Kafka (v8 on):

        a message that is not planted as damaged has the run's format and the run's number
        that number means the manifest's schema
        the job read every Avro message as verify's own decoder does
        `assists` in silver and late is what the simulator sent; NULL for every other event

    `assists`: event id -> value, of the run's rows in S and L (a row without a value too).
    Counted apart: `unknown_then`, a number that the job learned later (a replay can heal it), and
    `unknown_still`, a number that nobody has registered (a damaged message).
    """
    if wire is None:
        return {"checkable": False, "reason": "the manifest does not say how the messages lay in "
                                              "Kafka (before v8)"}
    problems: list[str] = []
    n = {"avro_rows": 0, "json_rows": 0, "decoded_alike": 0, "unknown_then": 0,
         "unknown_still": 0}
    mine = wire.schema_number
    if mine is not None and mine in reader.fingerprints \
            and reader.fingerprints[mine] != wire.schema_fingerprint:
        problems.append(f"number {mine} means {reader.fingerprints[mine][:12]} to the job, "
                        f"{str(wire.schema_fingerprint)[:12]} to the sender")
    for r in rows:
        avro = r.raw_bytes is not None
        n["avro_rows" if avro else "json_rows"] += 1
        if not r.planted and avro != (wire.format == "avro"):
            problems.append(f"{r.where}: {'Avro' if avro else 'JSON'} in a {wire.format} run")
        if r.raw_bytes is None:
            if r.decode_error is not None:
                problems.append(f"{r.where}: {r.decode_error}, but no bytes")
            continue
        read, wrong = reader.judge(r.raw_bytes, r.ingest_time, r.raw_value, r.decode_error)
        if wrong:
            problems.append(f"{r.where}: {wrong}")
        elif r.decode_error == UNKNOWN:
            n["unknown_still" if read.known_since is None else "unknown_then"] += 1
        else:
            n["decoded_alike"] += 1
        if not r.planted and read.number != mine:
            problems.append(f"{r.where}: number {read.number}, the run's is {mine}")
    sent = wire.assists or {}
    out: dict[str, Any] = {"checkable": True, **n, "assists_checked": 0}
    if wire.assists_omitted_reason is None:
        out["assists_checked"] = len(assists)
        problems += [f"{e}: assists {got}, sent {sent.get(e)}"
                     for e, got in sorted(assists.items()) if got != sent.get(e)]
    return {**out, "violations": len(problems), "examples": problems[:20]}


def r16_verdict(r: Mapping[str, Any]) -> tuple[str, list[str]]:
    if not r.get("checkable"):
        return f"not checkable: {r.get('reason')}", [f"R16 not checkable: {r.get('reason')}"]
    if r["violations"]:
        return "FAIL", [f"R16: {r['violations']} differences between the run's bytes and what the "
                        f"job made of them: {r['examples']}"]
    return "PASS", []
