"""common/registry.py against a small registry in this process, which answers as Karapace does.
The real one is asked in tests/registry (on GitHub, and here by hand)."""

from __future__ import annotations

import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

import pytest

from common import avro_wire, registry
from common.registry import Registry, RegistryRefused, RegistryUnavailable, register_ours
from simulator.avro_codec import SchemaNotRegistered, numbers_from
from simulator.config import SimulatorConfig
from simulator.main import run

V1, V2 = avro_wire.schema_text(1), avro_wire.schema_text(2)
SUBJECT = "t-value"


class Fake:
    """Numbers from 5 on, so that a number is never mistaken for a version."""

    def __init__(self) -> None:
        self.schemas: list[str] = []
        self.rule = "BACKWARD"
        self.asked: list[str] = []
        self.refuse = self.broken = False

    def answer(self, method: str, path: str, body: dict[str, Any]) -> tuple[int, Any]:
        self.asked.append(f"{method} {path}")
        known = [avro_wire.fingerprint(s) for s in self.schemas]
        if self.broken:
            return 503, {"error_code": 50003, "message": "no master"}
        if path.startswith("/config/"):
            self.rule = body.get("compatibility", self.rule)
            return 200, {"compatibilityLevel": self.rule}
        if method == "POST":
            print_ = avro_wire.fingerprint(body["schema"])
            if path.endswith("/versions"):
                if self.refuse:
                    return 409, {"error_code": 409, "message": "Incompatible schema"}
                if print_ not in known:
                    self.schemas.append(body["schema"])
                return 200, {"id": 5 + [*known, print_].index(print_)}
            if print_ not in known:
                return 404, {"error_code": 40403, "message": "Schema not found"}
            return 200, self.version(known.index(print_))
        if not self.schemas:
            return 404, {"error_code": 40401, "message": "Subject not found"}
        last = path.rsplit("/", 1)[1]
        return 200, (list(range(1, len(self.schemas) + 1)) if last == "versions"
                     else self.version(int(last) - 1))

    def version(self, i: int) -> dict[str, Any]:
        return {"subject": SUBJECT, "id": 5 + i, "version": i + 1,
                "schema": json.dumps(json.loads(self.schemas[i]))}          # its own spelling


@pytest.fixture
def fake() -> Iterator[tuple[Fake, str]]:
    state = Fake()

    class Handler(BaseHTTPRequestHandler):
        def handle_any(self) -> None:
            size = int(self.headers.get("Content-Length") or 0)
            status, body = state.answer(self.command, self.path.split("?")[0],
                                        json.loads(self.rfile.read(size) or b"{}"))
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        do_GET = do_POST = do_PUT = handle_any                              # noqa: N815

        def log_message(self, *_: Any) -> None: ...

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield state, f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


def test_registering_twice_changes_nothing_and_sets_the_rule(fake: tuple[Fake, str]) -> None:
    state, url = fake
    r = Registry(url)
    assert r.all(SUBJECT) == [] and r.find(SUBJECT, V1) is None
    first = register_ours(r, "t", [1, 2])
    assert [(x.number, x.version) for x in first] == [(5, 1), (6, 2)] == [
        (x.number, x.version) for x in register_ours(r, "t", [1, 2])]
    assert [x.fingerprint for x in first] == [avro_wire.fingerprint(s) for s in (V1, V2)]
    assert state.rule == "FULL_TRANSITIVE" and r.rule(SUBJECT) == "FULL_TRANSITIVE"
    assert state.asked.index(f"PUT /config/{SUBJECT}") < state.asked.index(
        f"POST /subjects/{SUBJECT}/versions")           # the rule holds before the first schema


def test_no_answer_and_a_no_are_two_things(fake: tuple[Fake, str]) -> None:
    state, url = fake
    state.refuse = True
    with pytest.raises(RegistryRefused) as no:
        Registry(url).register(SUBJECT, V2)
    assert (no.value.status, no.value.code) == (409, 409)
    state.broken = True
    with pytest.raises(RegistryUnavailable):
        Registry(url).all(SUBJECT)
    with pytest.raises(RegistryUnavailable):
        Registry("http://127.0.0.1:9", timeout_s=1).all(SUBJECT)            # nobody listens


def test_the_commands_exit_codes(fake: tuple[Fake, str], capsys: Any) -> None:
    state, url = fake
    ask = ["--topic", "t", "--url", url]
    assert registry.main(["register", *ask, "--versions", "1"]) == 0
    assert registry.main(["show", *ask]) == 0
    assert "number 5 = version 1, game_event_v1.avsc" in capsys.readouterr().out
    state.refuse = True
    assert registry.main(["register", *ask]) == 2
    assert registry.main(["show", "--topic", "t", "--url", "http://127.0.0.1:9"]) == 1


def test_the_simulator_never_registers(fake: tuple[Fake, str], monkeypatch: pytest.MonkeyPatch,
                                       tmp_path: Any) -> None:
    """Without the schema, or without a registry, it stops (exit 2) before anything is sent."""
    state, url = fake
    sent: list[Any] = []

    class Producer:
        def __init__(self, *_: Any) -> None: ...
        def check_topic(self) -> int: return 6                              # noqa: E704
        def topic_id(self) -> str: return "F_rleh6QQ-G9C3_3-lxn9w"          # noqa: E704
        def send(self, *a: Any, **_: Any) -> None: sent.append(a)           # noqa: E704

    monkeypatch.setattr("simulator.main.EventProducer", Producer)
    for where in (url, "http://127.0.0.1:9"):
        assert run(SimulatorConfig(num_matches=1, topic="t", registry_url=where,
                                   manifest_dir=str(tmp_path))) == 2
    assert sent == [] and state.schemas == [] and list(tmp_path.iterdir()) == []
    with pytest.raises(SchemaNotRegistered, match="game_event_v1.avsc"):
        numbers_from(Registry(url), "t", [1])
    register_ours(Registry(url), "t", [1, 2])
    assert numbers_from(Registry(url), "t", [2, 1]) == {2: 6, 1: 5}
