"""What is left of a gold step whose try ended early (D7.2c)? With the real wrapper (e2e.gold_run),
the real leases and a real container, in a Compose project and a folder of their own. Only the
container's work is a stand-in: it sleeps. Not a test_*.py file: it needs Docker and the image
valkyrie-spark:dev. `make test-airflow-runs` runs it."""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import textwrap
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from airflow import service
from e2e.gold_run import Paths
from streaming import lease

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "airflow" / "dags"))

import commands  # noqa: E402  (as Airflow does with its folder of DAGs)

COMPOSE = """
services:
  spark-gold:
    profiles: ["batch"]
    image: valkyrie-spark:dev
    pull_policy: never
    init: true                  # as the real service
    network_mode: none
    entrypoint: ["sh", "-c", "echo at work; exec sleep $SLEEPS", "gold"]
    environment: {SLEEPS: "60"}
"""
# `make gold`, with the stand-in instead of the project's own containers and lake.
GOLD = """
import json, sys
from dataclasses import asdict
from pathlib import Path
from e2e import docker_ops as d, gold_run as gr
folder, project = Path(sys.argv[1]), sys.argv[2]
d.COMPOSE = ("docker", "compose", "-f", str(folder / "compose.yml"), "-p", project)
rep = gr.run(gr.docker_run_gold, gr.Paths(folder / "_control" / "silver_batches"),
             gold_running=lambda: d.service_running("spark-gold", project),
             stop_container=gr.docker_stop_container)
print("GOLD " + json.dumps(asdict(rep), default=str))
sys.exit(rep.exit_code)
"""


class StandIn:
    def __init__(self, folder: Path) -> None:
        self.folder, self.project = folder, f"valkyrie-test-gold-{os.getpid()}-{time.time_ns()}"
        self.lease = folder / "_control" / "gold.lease"
        self.lease.parent.mkdir()
        self.works_for(60)

    def works_for(self, seconds: int) -> None:
        (self.folder / "compose.yml").write_text(COMPOSE.replace("$SLEEPS", str(seconds)))

    @property
    def command(self) -> list[str]:
        return [sys.executable, "-c", GOLD, str(self.folder), self.project]

    def containers(self, *only: str) -> list[str]:
        r = subprocess.run(["docker", "ps", "-aq", *only, "--filter",
                            f"label=com.docker.compose.project={self.project}"],
                           capture_output=True, text=True, check=True, timeout=30)
        return r.stdout.split()

    def try_again(self) -> tuple[str, dict[str, Any]]:
        """The next try: how it ended, and what its GOLD line says."""
        lines: list[str] = []
        try:
            commands.run_command(self.command, 20, lines.append)
            how = "done"
        except (commands.Failed, commands.Refused) as why:
            how = type(why).__name__
        return how, dict(json.loads(lines[-1].removeprefix("GOLD ")))


@pytest.fixture
def gold(tmp_path: Path) -> Iterator[StandIn]:
    stand_in = StandIn(tmp_path)
    yield stand_in
    for name in stand_in.containers():
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, check=False, timeout=30)


def wait_for(what: str, ready: Any, limit_s: float = 30) -> None:
    end = time.monotonic() + limit_s
    while not ready():
        assert time.monotonic() < end, what
        time.sleep(0.1)


def task(gold: StandIn, channel: Any = None) -> subprocess.Popen[bytes]:
    """The task's process, in a group of its own as Airflow makes it; its container is at work.
    `channel`: what Airflow gives each task as its standard input."""
    p = subprocess.Popen([sys.executable, "-c", textwrap.dedent(f"""
        import sys
        sys.path.insert(0, {str(ROOT / 'airflow/dags')!r})
        from commands import run_command
        run_command({gold.command!r}, 60)
        """)], process_group=0, stdin=channel, stdout=subprocess.DEVNULL,
                         stderr=subprocess.DEVNULL)
    wait_for("the container runs", lambda: gold.containers("--filter", "status=running"))
    return p


def killed(gold: StandIn, channel: Any = None) -> str:
    """The task gets SIGKILL. Nobody has time to pass anything on: the container works on."""
    p = task(gold, channel)
    p.kill()
    p.wait(5)
    held = lease.read(gold.lease)
    assert held is not None
    wait_for("the wrapper is gone", lambda: not lease.pid_alive(held.pid), 5)
    [container] = gold.containers("--filter", "status=running")
    return container


def heals_at_once(gold: StandIn) -> None:
    """The dead try's lease is still there. The next try takes it over, and does its work."""
    left = lease.read(gold.lease)
    assert left is not None
    gold.works_for(0)
    how, said = gold.try_again()
    assert (how, said["status"], said["takeover"]["stale"]["pid"]) == ("done", "done", left.pid)
    assert lease.read(gold.lease) is None


def test_at_the_limit_the_container_ends_too(gold: StandIn) -> None:
    t0 = time.monotonic()
    with pytest.raises(commands.Failed, match="stopped after 5 s"):
        commands.run_command(gold.command, 5)
    assert time.monotonic() - t0 < 15 and gold.containers() == []
    heals_at_once(gold)


def test_the_container_ends_when_airflow_ends_the_task(gold: StandIn) -> None:
    p = task(gold)
    os.killpg(p.pid, signal.SIGTERM)
    p.wait(15)
    assert gold.containers() == []
    heals_at_once(gold)


def test_the_next_try_stops_the_container_of_a_killed_task(gold: StandIn) -> None:
    """And then does the work itself: not busy, not a second container next to the first (D7.4b)."""
    killed(gold)
    token = lease.read(gold.lease).holder                             # type: ignore[union-attr]
    gold.works_for(0)
    t0 = time.monotonic()
    how, said = gold.try_again()
    assert (how, said["status"], said["stopped"]) == ("done", "done", token)
    assert said["takeover"]["stale"]["holder"] == token and time.monotonic() - t0 < 15
    assert gold.containers() == [] and lease.read(gold.lease) is None


def test_airflow_hears_at_once_that_a_task_was_killed(gold: StandIn) -> None:
    """Its supervisor waits until the task's channel is closed everywhere. `docker compose run` had
    inherited it, and lives as long as the container: 41 s in the first live kill (D7.5)."""
    airflows_end, tasks_end = socket.socketpair()
    with airflows_end, tasks_end:
        killed(gold, tasks_end)
        tasks_end.close()
        airflows_end.settimeout(5)
        assert airflows_end.recv(1) == b""                    # closed, though the container works
    assert gold.containers("--filter", "status=running")


def test_the_container_of_another_run_is_never_stopped(gold: StandIn) -> None:
    """The lease names a dead run, but the container that works belongs to somebody else."""
    container = killed(gold)
    held = json.loads(gold.lease.read_text())
    gold.lease.write_text(json.dumps({**held, "holder": "gold-somebody-else"}))
    how, said = gold.try_again()
    assert (how, said["status"], said["stopped"]) == ("Failed", "busy", None)
    assert [container] == gold.containers("--filter", "status=running")


@pytest.mark.parametrize("ends_by", ["SIGTERM", "SIGTERM, and its container with it", "SIGKILL"])
def test_airflow_stop_leaves_no_container(gold: StandIn, monkeypatch: pytest.MonkeyPatch,
                                          capsys: pytest.CaptureFixture[str],
                                          ends_by: str) -> None:
    """With a real systemd service in the place of Airflow. systemd signals all its processes at
    once. SIGTERM: with Docker 29.9 that does not end the container, with 29.10 it does, and then
    nothing is left to say (the second case plays that). After SIGKILL nobody could pass anything
    on: only `make airflow-stop` itself looks after the container (D5.1)."""
    unit = f"{gold.project}.service"
    subprocess.run(["systemd-run", "--user", "--quiet", "--collect", f"--unit={unit}",
                    f"--working-directory={ROOT}", "-p", "TimeoutStopSec=15",
                    "-p", f"KillSignal={ends_by.partition(',')[0]}", *gold.command],
                   check=True, timeout=30)
    monkeypatch.setattr(service, "SERVICES", {gold.project: []})
    monkeypatch.setattr(service, "SLICE", f"{gold.project}.slice")
    monkeypatch.setattr(service, "unit", lambda name: f"{name}.service")
    monkeypatch.setattr(service, "REPO", gold.folder)
    monkeypatch.setattr(service.gold_run, "Paths",
                        lambda control=Path("_control/silver_batches"): Paths(control))
    stop_container, left = service.gold_run.docker_stop_container, []

    def noted(token: str) -> bool:
        if "with it" in ends_by:
            subprocess.run(["docker", "rm", "-f", *gold.containers()], check=True,
                           capture_output=True, timeout=30)
        left.extend(gold.containers())
        return stop_container(token)

    monkeypatch.setattr(service.gold_run, "docker_stop_container", noted)
    wait_for("the container runs", lambda: gold.containers("--filter", "status=running"))
    service.stop()
    said = "its container is stopped" in capsys.readouterr().out
    assert gold.containers() == []
    assert left if said else ends_by != "SIGKILL"        # never said without a container to stop
    heals_at_once(gold)
