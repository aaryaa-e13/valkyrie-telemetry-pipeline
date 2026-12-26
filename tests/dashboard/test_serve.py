"""make dashboard itself (Phase 9): on this laptop only, without usage statistics, and Ctrl+C ends
it."""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import time
import urllib.request
from collections.abc import Iterator
from pathlib import Path

import pytest

from dashboard.snapshot import FOLDER
from tests.dashboard.conftest import Args

ROOT = Path(__file__).resolve().parents[2]


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def listens_on(port: int) -> set[str]:
    """The addresses on which somebody listens at this port, from the kernel's own tables."""
    out = set()
    for table in map(Path, ("/proc/net/tcp", "/proc/net/tcp6")):
        if not table.exists():                          # a machine without IPv6 has no second one
            continue
        for line in table.read_text().splitlines()[1:]:
            address, state = line.split()[1], line.split()[3]
            host, _, at = address.rpartition(":")
            if state == "0A" and int(at, 16) == port:
                out.add(host)
    return out


@pytest.fixture(params=["postgres", "snapshot"])
def started(request: pytest.FixtureRequest, role: Args, tmp_path: Path
            ) -> Iterator[tuple[subprocess.Popen[bytes], int, Path]]:
    port, log = free_port(), tmp_path / "log.txt"
    env = {**os.environ, "STREAMLIT_SERVER_PORT": str(port)}
    if request.param == "postgres":
        env["WAREHOUSE_DB"] = str(request.getfixturevalue("released")["dbname"])
    else:                                                  # and Postgres is somewhere else
        env |= {"DASHBOARD_SOURCE": "snapshot", "DASHBOARD_SNAPSHOT": str(FOLDER),
                "WAREHOUSE_PORT": "1"}
    with log.open("wb") as out:
        p = subprocess.Popen(["make", "dashboard"], cwd=ROOT, env=env, stdout=out,
                             stderr=subprocess.STDOUT, start_new_session=True)
        try:
            until = time.monotonic() + 60
            while listens_on(port) == set() and p.poll() is None and time.monotonic() < until:
                time.sleep(0.1)
            yield p, port, log
        finally:
            if p.poll() is None:
                os.killpg(p.pid, signal.SIGKILL)
                p.wait(10)


def test_make_dashboard(started: tuple[subprocess.Popen[bytes], int, Path], role: Args) -> None:
    p, port, log = started
    assert listens_on(port) == {"0100007F"}, log.read_text()      # 127.0.0.1, and nothing else
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/_stcore/health", timeout=10) as answer:
        assert answer.read() == b"ok"
    os.killpg(p.pid, signal.SIGINT)                               # what Ctrl+C sends
    p.wait(15)
    assert listens_on(port) == set()
    said = log.read_text()
    assert "Traceback" not in said and role["password"] not in said
    assert "External URL" not in said and "Network URL" not in said


def test_it_never_starts_or_changes_postgres() -> None:
    """`make warehouse-up` makes the container new if a WAREHOUSE_* variable is set: that stopped
    the shared Postgres in the middle of other tests once (WHAT_BROKE, Phase 9)."""
    for target in ("dashboard", "dashboard-snapshot"):
        for more in ([], ["DASHBOARD_SOURCE=snapshot"]):
            plan = subprocess.run(["make", "-n", target, *more], cwd=ROOT, text=True,
                                  capture_output=True, check=True).stdout
            assert "dashboard" in plan and "docker" not in plan and "warehouse-up" not in plan


def test_the_settings_that_streamlit_really_uses() -> None:
    env = {k: v for k, v in os.environ.items() if not k.startswith("STREAMLIT_")}
    shown = subprocess.run([ROOT / ".venv-dashboard/bin/python", "-m", "streamlit", "config",
                            "show"], cwd=ROOT, env=env, text=True, capture_output=True, check=True)
    values = [x.split("#")[0].strip() for x in shown.stdout.splitlines() if x[:1] not in ("#", "")]
    for setting in ('address = "127.0.0.1"', "port = 8501", "gatherUsageStats = false",
                    'showErrorDetails = "none"', "headless = true"):
        assert setting in values, values
