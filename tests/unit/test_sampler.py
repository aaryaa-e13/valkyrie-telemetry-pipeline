"""The laptop's side of the monitoring (Phase 8, slice 8.1): no Docker, no Airflow needed."""

from __future__ import annotations

import json
import os
import socket
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from monitoring import sampler
from streaming import lease

NOW = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)


def answers(monkeypatch, **by_word: str | None) -> list[list[str]]:
    asked: list[list[str]] = []

    def ask(cmd, timeout=10):
        asked.append(list(cmd))
        return next((text for word, text in by_word.items() if word in cmd), None)
    monkeypatch.setattr(sampler, "ask", ask)
    return asked


def test_containers(monkeypatch):
    answers(monkeypatch, ps="valkyrie-spark exited\nvalkyrie-kafka running\n",
            exec="limit 1073741824\ncurrent 640\nanon 488\nfile 130\ninactive_file 100\n",
            inspect="/valkyrie-spark true\n/valkyrie-kafka false\n")
    got = sampler.containers()
    assert got["up"] == [[["job"], 0], [["postgres"], 0], [["kafka"], 1]]
    assert {kind: n for (_, kind), n in got["container_memory_bytes"]} == {
        "anon": 488, "file": 130, "used": 540, "limit": 1073741824}
    assert got["container_oom_killed"] == [[["valkyrie-spark"], 1], [["valkyrie-kafka"], 0]]


def test_docker_silent_is_not_everything_down(monkeypatch):
    answers(monkeypatch)
    with pytest.raises(RuntimeError):
        sampler.containers()


@pytest.mark.parametrize(("text", "want"), [
    ("limit max\nanon 5\nfile 6\n", {"anon": 5, "file": 6}), (None, {}), ("", {}),
    ("limit 12\ncurrent 7\n", {"limit": 12})])
def test_memory(text, want):
    assert sampler.memory(text) == want


def test_airflow_silent_page_means_not_healthy(monkeypatch):
    answers(monkeypatch)
    got = sampler.airflow(1)
    assert got["up"] == [[["airflow"], 0]]
    assert got["airflow_healthy"] == [[[p], 0] for p in sampler.AIRFLOW_PARTS]
    assert "airflow_memory_bytes" not in got and got["airflow_restarts"] == []


def test_leases(tmp_path):
    started = NOW - timedelta(minutes=11)
    mine = {"holder": "me", "started_at": started.isoformat(), "host": socket.gethostname(),
            "pid": os.getpid(), "boot_id": lease.boot_id(),
            "pid_started": lease.process_start(os.getpid())}
    (tmp_path / "writer.lease").write_text(json.dumps(mine))
    stranger = mine | {"pid_started": 1}             # my number, but another process had it then
    (tmp_path / "gold.lease").write_text(json.dumps(stranger))
    got = sampler.leases(tmp_path, NOW.timestamp())
    assert got == {"lease_age_seconds": [[["writer"], 660], [["gold"], 660]],
                   "lease_owner_alive": [[["writer"], 1], [["gold"], 0]]}


def test_lease_nobody_can_read_still_has_an_age(tmp_path):
    file = tmp_path / "gold.lease"
    file.write_text("half a li")
    os.utime(file, (NOW.timestamp() - 5, NOW.timestamp() - 5))
    got = sampler.leases(tmp_path, NOW.timestamp())
    assert got["lease_age_seconds"] == [[["gold"], 5]]


def test_markers_and_verdict(tmp_path):
    (tmp_path / "expected").mkdir()
    (tmp_path / "expected" / "job").write_text("yes\n")
    (tmp_path / "expected" / "postgres").write_text("no\n")
    assert sampler.markers(tmp_path / "expected") == {
        "expected": [[["job"], 1], [["postgres"], 0], [["airflow"], 0]]}
    file = tmp_path / "verify.json"
    assert sampler.verdict(file, 1000) == {}
    file.write_text('{"at": 900, "exit": 1}')
    assert sampler.verdict(file, 1000) == {"verify_passed": [[[], 0]],
                                           "verify_age_seconds": [[[], 100]]}


def test_sample_names_a_part_that_failed_and_keeps_the_rest(tmp_path, monkeypatch):
    answers(monkeypatch)
    got = sampler.sample(tmp_path, tmp_path, 1, NOW.timestamp())
    assert set(got["failed"]) == {"containers"}
    assert got["at"] == NOW.timestamp() and got["numbers"]["expected"]
    assert got["numbers"]["up"] == [[["airflow"], 0]]


def test_write_is_whole_and_leaves_one_file(tmp_path: Path):
    file = tmp_path / "monitoring" / "host.json"
    sampler.write(file, {"at": 1})
    sampler.write(file, {"at": 2})
    assert json.loads(file.read_text()) == {"at": 2}
    assert [f.name for f in file.parent.iterdir()] == ["host.json"]
