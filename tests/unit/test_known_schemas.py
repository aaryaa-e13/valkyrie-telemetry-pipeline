"""streaming/known_schemas.py: what the job remembers of the registry (Phase 5, D5.4)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from common import avro_wire
from common.registry import Registered, RegistryRefused, RegistryUnavailable
from streaming import known_schemas as ks
from streaming.start_guard import BronzeStartupError

V1, V2 = avro_wire.schema_text(1), avro_wire.schema_text(2)
T1, T2 = datetime(2026, 12, 25, 8, tzinfo=UTC), datetime(2026, 12, 25, 9, tzinfo=UTC)


class Fake:
    url = "http://registry"

    def __init__(self, *schemas: tuple[int, str], error: Exception | None = None) -> None:
        self.schemas, self.error = schemas, error

    def all(self, subject: str) -> list[Registered]:
        assert subject == "t-value"
        if self.error:
            raise self.error
        return [Registered(n, i + 1, s) for i, (n, s) in enumerate(self.schemas)]


def start(cp: Path, *schemas: tuple[int, str], now: datetime = T1, **kw: Any
          ) -> dict[int, ks.Known]:
    return ks.at_start(cp, "t", Fake(*schemas, **kw), now)  # type: ignore[arg-type]


def test_a_number_is_learned_once_and_kept(tmp_path: Path) -> None:
    assert list(start(tmp_path, (5, V1))) == [5]
    before = (tmp_path / ks.FILE_NAME).read_bytes()
    # The registry spells the schema in its own way: the same schema.
    start(tmp_path, (5, json.dumps(json.loads(V1), indent=3)), now=T2)
    assert (tmp_path / ks.FILE_NAME).read_bytes() == before, "nothing new: not written"
    known = start(tmp_path, (5, V1), (6, V2), now=T2)
    assert {n: k.since for n, k in known.items()} == {5: "2026-12-25T08:00:00.000+00:00",
                                                      6: "2026-12-25T09:00:00.000+00:00"}
    assert ks.load(tmp_path) == known
    assert known[6].fingerprint == avro_wire.fingerprint(V2)


@pytest.mark.parametrize("error", [RegistryUnavailable("off"), RegistryRefused(500, None, "x")])
def test_without_an_answer_the_job_goes_on_with_the_file(tmp_path: Path, error: Exception) -> None:
    assert start(tmp_path, error=error) == {}                       # the very first start
    known = start(tmp_path, (5, V1))
    assert start(tmp_path, error=error) == known
    assert ks.at_start(tmp_path, "t", None) == known


def test_a_number_that_means_another_schema_now_is_refused(tmp_path: Path) -> None:
    start(tmp_path, (1, V1), (2, V2))
    before = (tmp_path / ks.FILE_NAME).read_bytes()
    with pytest.raises(BronzeStartupError, match="number 1 means another schema now") as e:
        start(tmp_path, (1, V2), (2, V1))
    assert "WHAT TO DO NEXT" in str(e.value)
    assert (tmp_path / ks.FILE_NAME).read_bytes() == before
    odd = json.dumps({"type": "record", "name": "x", "fields": []})
    with pytest.raises(BronzeStartupError, match="number 2 means another"):
        start(tmp_path, (1, V1), (2, odd))                           # unreadable, and known


def test_a_registry_that_forgot_a_number_changes_nothing(tmp_path: Path) -> None:
    known = start(tmp_path, (1, V1), (2, V2))
    assert start(tmp_path, (1, V1)) == known
    assert start(tmp_path) == known


def without(name: str) -> str:
    s = json.loads(V1)
    return json.dumps({**s, "fields": [f for f in s["fields"] if f["name"] != name]})


def with_type(name: str, kind: Any) -> str:
    s = json.loads(V2)
    fields = [{**f, "type": kind} if f["name"] == name else f for f in s["fields"]]
    if name not in {f["name"] for f in fields}:
        fields.append({"name": name, "type": kind})
    return json.dumps({**s, "fields": fields})


@pytest.mark.parametrize("schema,why", [
    (without("event_id"), "event_id is missing"),
    (with_type("gold", ["null", "string"]), "gold has another type"),
    (with_type("event_time", "long"), "event_time has another type"),
    (with_type("assists", ["null", "string"]), "assists has another type"),
    (with_type("perks", {"type": "array", "items": "string"}), "perks has a type"),
    ('{"type": "string"}', "it is no record"),
    ('{"type": "record", "fields": 7}', "not understood"),
])
def test_a_schema_that_gives_no_event_is_left_out(tmp_path: Path, schema: str, why: str) -> None:
    assert why in str(ks.unreadable_because(schema))
    assert list(start(tmp_path, (1, V1), (2, schema))) == [1], "the good one is still read"
    assert list(ks.load(tmp_path)) == [1]


def test_schemas_the_job_can_read() -> None:
    assert [ks.unreadable_because(s) for s in (V1, V2, without("gold"),
                                               with_type("mood", ["null", "string"]))] == [None] * 4


@pytest.mark.parametrize("text", [
    "", "{", "[]", '{"schemas": [{"number": 1}]}',
    json.dumps({"schemas": [{"number": 1, "schema": V1, "fingerprint": "0" * 64,
                             "since": "2026-12-25T08:00:00+00:00"}]}),
    json.dumps({"schemas": [{"number": 1, "schema": V1, "fingerprint": avro_wire.fingerprint(V1),
                             "since": "2026-12-25T08:00:00"}]}),
    json.dumps({"schemas": [{"number": 1, "schema": V1, "fingerprint": avro_wire.fingerprint(V1),
                             "since": "2026-12-25T08:00:00+00:00"}] * 2}),
])
def test_a_file_that_does_not_read_is_refused_and_kept(tmp_path: Path, text: str) -> None:
    (tmp_path / ks.FILE_NAME).write_text(text)
    with pytest.raises(BronzeStartupError, match="does not read"):
        start(tmp_path, (1, V1))
    assert (tmp_path / ks.FILE_NAME).read_text() == text


def test_a_crash_while_writing_leaves_the_old_file(tmp_path: Path,
                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    start(tmp_path, (1, V1))

    def dies(*_: Any) -> None:
        raise OSError("disk full")
    monkeypatch.setattr(ks.os, "replace", dies)
    with pytest.raises(OSError, match="disk full"):
        start(tmp_path, (1, V1), (2, V2))
    assert list(ks.load(tmp_path)) == [1]
    assert [f.name for f in tmp_path.iterdir()] == [ks.FILE_NAME]
