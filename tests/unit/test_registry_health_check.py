"""The registry's health check, as docker-compose.yml has it, against every kind of answer.

No Docker.
With the real registry: tests/registry/test_health_check.py (make test-registry).
"""

from __future__ import annotations

import subprocess
import sys
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
CHECK = yaml.safe_load((ROOT / "docker-compose.yml").read_text())["services"][
    "schema-registry"]["healthcheck"]


@pytest.fixture
def registry() -> Iterator[tuple[HTTPServer, dict[str, tuple[int, bytes]]]]:
    answers: dict[str, tuple[int, bytes]] = {"/subjects": (200, b"[]")}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            code, body = answers.get(self.path, (404, b"{}"))
            self.send_response(code)
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server, answers
    server.shutdown()
    server.server_close()


def healthy(port: int) -> bool:
    kind, _python, *rest = CHECK["test"]
    assert kind == "CMD"
    command = [a.replace("localhost:8081", f"127.0.0.1:{port}") for a in rest]
    assert command != rest
    done = subprocess.run([sys.executable, *command], capture_output=True, timeout=30, check=False)
    assert done.returncode in (0, 1)                        # Docker knows no other exit code
    return done.returncode == 0


@pytest.mark.parametrize(("code", "body", "well"), [
    (200, b'{"master_available":true}', True),
    (200, b'{"master_available":false}', False),            # it reads, but cannot write yet
    (200, b'{"master_available":"true"}', False), (200, b"{}", False), (200, b"[]", False),
    (200, b"no json", False), (500, b'{"master_available":true}', False),
    (404, b"{}", False)])
def test_healthy_means_that_the_registry_says_it_can_write(registry, code, body, well) -> None:
    server, answers = registry
    answers["/master_available"] = (code, body)
    assert healthy(server.server_port) is well


def test_a_registry_that_does_not_answer_is_not_healthy(registry) -> None:
    server, _ = registry
    port = server.server_port
    server.shutdown()
    server.server_close()
    assert healthy(port) is False
