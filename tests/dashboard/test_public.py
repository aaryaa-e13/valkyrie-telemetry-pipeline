"""The public page (Phase 9): started the way a hosting service does it, opened the way a browser
does it.

AppTest cannot show this: it puts the project's folder on Python's path by itself, and that is
exactly what was missing. So these tests take a bare copy of the repo, start Streamlit's own command
in it, and speak Streamlit's protocol over its connection."""

from __future__ import annotations

import os
import re
import subprocess
import tarfile
import time
from collections.abc import Iterator
from importlib import metadata
from pathlib import Path
from typing import NamedTuple

import pytest
from packaging.requirements import Requirement
from streamlit.proto.BackMsg_pb2 import BackMsg
from streamlit.proto.ForwardMsg_pb2 import ForwardMsg
from websockets.sync.client import connect
from websockets.typing import Origin, Subprotocol

from tests.dashboard.test_serve import ROOT, free_port, listens_on

PUBLIC = "dashboard/public"
DRIVER = 'raise ImportError("this page has no database driver")\n'


def bare_copy(to: Path) -> Path:
    """What a clone would have: no .env, no environments, no data. With the changes that are not
    committed yet, if there are any (`git stash create` stores them and touches nothing)."""
    def git(*args: str) -> str:
        return subprocess.run(["git", *args], cwd=ROOT, check=True, text=True,
                              capture_output=True).stdout.strip()
    tar = to / "repo.tar"
    git("archive", "--output", str(tar), git("stash", "create") or "HEAD")
    with tarfile.open(tar) as t:
        t.extractall(to / "repo", filter="data")
    return to / "repo"


class Server(NamedTuple):
    port: int
    repo: Path
    log: Path


@pytest.fixture(scope="module")
def server(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Server]:
    """`streamlit run`, with an environment that wants to lead it to Postgres."""
    tmp, port = tmp_path_factory.mktemp("public"), free_port()
    repo, log = bare_copy(tmp), tmp / "log.txt"
    assert not (repo / ".env").exists()
    for name in ("psycopg", "psycopg_binary"):                  # as if it were not installed
        (tmp / "no_driver" / name).mkdir(parents=True)
        (tmp / "no_driver" / name / "__init__.py").write_text(DRIVER)
    env = {"PATH": os.environ["PATH"], "HOME": str(tmp), "PYTHONPATH": str(tmp / "no_driver"),
           "DASHBOARD_SOURCE": "postgres", "DASHBOARD_SNAPSHOT": "/nowhere", "WAREHOUSE_PORT": "1",
           # and no question leaves this machine, whatever the settings say
           "HTTP_PROXY": "http://127.0.0.1:1", "HTTPS_PROXY": "http://127.0.0.1:1"}
    with log.open("wb") as out:
        p = subprocess.Popen([ROOT / ".venv-dashboard/bin/streamlit", "run", f"{PUBLIC}/app.py",
                              "--server.port", str(port)], cwd=repo, env=env, stdout=out,
                             stderr=subprocess.STDOUT)
        try:
            until = time.monotonic() + 60
            while listens_on(port) == set() and p.poll() is None and time.monotonic() < until:
                time.sleep(0.1)
            yield Server(port, repo, log)
        finally:
            p.kill()
            p.wait(10)


def visit(port: int, page: str) -> str:
    """Opens one page like a browser, and gives back everything that the server sent for it."""
    ask = BackMsg()
    ask.rerun_script.page_name = page
    said: list[str] = []
    with connect(f"ws://127.0.0.1:{port}/_stcore/stream", origin=Origin(f"http://127.0.0.1:{port}"),
                 subprotocols=[Subprotocol("streamlit")], max_size=None) as ws:
        ws.send(ask.SerializeToString())
        while True:
            data = ws.recv(timeout=60)
            assert isinstance(data, bytes)
            msg = ForwardMsg.FromString(data)
            said.append(str(msg))
            if msg.WhichOneof("type") == "script_finished":
                assert msg.script_finished == ForwardMsg.FINISHED_SUCCESSFULLY
                return "\n".join(said)


@pytest.mark.parametrize(("page", "title", "word"), [
    ("", "Champions", "The simulator flips a coin"), ("matches", "Matches", "10 players"),
    ("players", "Players to look at", "A flag is a hint, not a verdict")])
def test_a_visitor_sees_the_page(server: Server, page: str, title: str, word: str) -> None:
    said = visit(server.port, page)
    assert f'body: "{title}"' in said and word in said, server.log.read_text()
    for sentence in ("All matches here are simulated.", "https://github.com/",
                     "simulated matches** went through Kafka", "A saved snapshot of"):
        assert sentence in said, sentence
    assert "Gold run" not in said                    # the numbers for whoever runs the warehouse
    assert "exception {" not in said and "Postgres" not in said
    assert "Traceback" not in server.log.read_text()


def test_it_is_open_to_the_network_and_make_dashboard_is_not(server: Server) -> None:
    assert listens_on(server.port) == {"00000000"}, server.log.read_text()
    until = time.monotonic() + 30
    while "URL:" not in server.log.read_text() and time.monotonic() < until:
        time.sleep(0.1)
    # Streamlit's own way is to ask a service on the internet for this machine's address.
    said = server.log.read_text()
    assert "URL: http://localhost" in said and "Network URL" not in said
    assert 'address = "127.0.0.1"' in (server.repo / ".streamlit/config.toml").read_text()


def pins(file: str) -> dict[str, str]:
    lines = (ROOT / file).read_text(encoding="utf-8").splitlines()
    found = [re.fullmatch(r"([A-Za-z0-9._-]+)==(\S+)", x) for x in lines if x and x[0] != "#"]
    assert all(found), "a line without a pinned version"
    return {re.sub(r"[-_.]+", "-", m[1]).lower(): m[2] for m in found if m}


def test_its_packages() -> None:
    """The same versions as .venv-dashboard, all that they need, and no database driver."""
    public, ours = pins(f"{PUBLIC}/requirements.txt"), pins("requirements/dashboard.txt")
    assert public.items() <= ours.items()
    assert not [name for name in public if "psycopg" in name or "sql" in name]
    assert {"streamlit", "pyarrow"} <= set(public)
    for name in public:
        for text in metadata.distribution(name).requires or []:
            r = Requirement(text)
            if r.marker is None or r.marker.evaluate({"extra": ""}):
                assert re.sub(r"[-_.]+", "-", r.name).lower() in public, f"{name} needs {r.name}"
