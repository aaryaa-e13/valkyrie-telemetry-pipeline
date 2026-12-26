"""Healthy means "it can write": the real registry, and one that may only read (D5.3).

At its start the registry answers questions some seconds before it can write. Karapace has a setting
that keeps it there: a registry that may never become the leader. It runs beside the real one, with
a topic and a group of its own, and writes nothing.
"""

from __future__ import annotations

import json
import subprocess
import time
import uuid
from collections.abc import Callable, Iterator
from typing import Any

import pytest

REAL = "valkyrie-schema-registry"
WRITE = ["curl", "-s", "-m", "10", "-o", "/dev/null", "-w", "%{http_code}", "-X", "POST",
         "-H", "Content-Type: application/vnd.schemaregistry.v1+json",
         "-d", json.dumps({"schema": '"string"'}),
         "http://localhost:8081/subjects/health-check-value/versions"]


def docker(*args: str, check: bool = True) -> str:
    done = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=120,
                          check=False)
    assert not check or done.returncode == 0, done.stderr
    return done.stdout.strip()


def health(name: str) -> dict[str, Any]:
    return dict(json.loads(docker("inspect", "-f", "{{json .State.Health}}", name)))


def until(what: Callable[[], bool], seconds: float) -> None:
    end = time.monotonic() + seconds
    while not what():
        assert time.monotonic() < end, "it took too long"
        time.sleep(0.5)


@pytest.fixture
def only_reads() -> Iterator[str]:
    name = f"valkyrie-registry-readonly-{uuid.uuid4().hex[:8]}"
    docker("compose", "--profile", "registry", "run", "-d", "--rm", "--no-deps", "--name", name,
           "-e", "KARAPACE_MASTER_ELIGIBILITY=false", "-e", "KARAPACE_GROUP_ID=registry-readonly",
           "-e", "KARAPACE_TOPIC_NAME=_schemas-registry-test-readonly", "schema-registry")
    yield name
    docker("stop", "-t", "10", name, check=False)            # --rm: it is gone then


def test_a_registry_that_answers_but_cannot_write_is_not_healthy(only_reads: str) -> None:
    def answers() -> bool:
        return docker("exec", only_reads, "curl", "-s", "-m", "3", "-w", "%{http_code}",
                      "http://localhost:8081/subjects", check=False) == "[]200"

    until(answers, 60)
    assert docker("exec", only_reads, *WRITE)[0] == "5"        # the state that we want to catch
    seen = {look["Start"] for look in health(only_reads)["Log"] or []}
    until(lambda: len({look["Start"] for look in health(only_reads)["Log"] or []} - seen) >= 2, 40)
    assert answers()                                         # all that time it answered questions
    now = health(only_reads)
    assert now["Status"] != "healthy"
    assert [look["ExitCode"] for look in now["Log"] if look["Start"] not in seen][-2:] == [1, 1]


def test_the_real_registry_is_healthy() -> None:
    """The other side: `make registry-up` waits for exactly this."""
    assert health(REAL)["Status"] == "healthy"
