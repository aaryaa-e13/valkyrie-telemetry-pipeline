"""The watchman that runs the README's commands on a new machine (D10.10):
.github/first_start.py and its workflow. The commands here are stand-ins; the real ones run on
GitHub."""

from __future__ import annotations

import importlib.util
import os
import re
import socket
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from types import ModuleType

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
README = (ROOT / "README.md").read_text(encoding="utf-8")
FLOWS = ROOT / ".github/workflows"
# Its answer is what Streamlit's would be. It ends at Ctrl+C, as make and Streamlit do.
SERVES = """import http.server, sys
class Ok(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(int(sys.argv[2])); self.end_headers(); self.wfile.write(b"ok")
http.server.HTTPServer(("127.0.0.1", int(sys.argv[1])), Ok).serve_forever()
"""


@pytest.fixture
def script() -> ModuleType:
    """A new copy for each test, so that a changed limit does not stay."""
    spec = importlib.util.spec_from_file_location("first_start", ROOT / ".github/first_start.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules["first_start"] = module                      # dataclasses need the module there
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture
def clone(script: ModuleType, tmp_path: Path, port: int, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A folder with a README and a `make` that does what the file `<target>.sh` says."""
    (tmp_path / "serves.py").write_text(SERVES)
    (tmp_path / "make").write_text(
        f'#!/bin/bash\ncd {tmp_path}; echo "$*" >> calls; [ -f "$1.sh" ] || exit 0; . "./$1.sh"\n')
    (tmp_path / "make").chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(tmp_path / "summary.md"))
    monkeypatch.setattr(script, "ROOT", tmp_path)
    monkeypatch.setattr(script, "HEALTH", f"http://127.0.0.1:{port}/_stcore/health")
    return tmp_path


def result(script: ModuleType, clone: Path, *lines: str) -> tuple[int, list[str], str]:
    """Its exit code, what it called, and what it wrote into the run's summary."""
    (clone / "README.md").write_text("\n".join(["## Run it", "```bash", *lines, "```", ""]))
    code = script.main()
    return code, (clone / "calls").read_text().splitlines(), (clone / "summary.md").read_text()


def free(port: int) -> bool:
    with socket.socket() as s:
        return s.connect_ex(("127.0.0.1", port)) != 0


def cmdline(process: int) -> str:
    try:
        return Path(f"/proc/{process}/cmdline").read_text()
    except OSError:
        return ""


def soon(true: Callable[[], bool]) -> bool:
    """A killed process needs a moment to be gone."""
    until = time.monotonic() + 5
    while not true() and time.monotonic() < until:
        time.sleep(0.05)
    return true()


# --- the README ---------------------------------------------------------------------------------

def test_the_real_readme_gives_five_commands_that_exist(script):
    todo = script.commands(README)
    assert len(todo) == 5                                    # its text and the workflow say "five"
    targets = [t for c in todo for t in c.removeprefix("make ").split()]
    known = set(re.findall(r"^([\w-]+(?: [\w-]+)*):(?!=)", (ROOT / "Makefile").read_text(), re.M))
    assert all(c.startswith("make ") for c in todo) and set(targets) <= known
    # Only the last one is a server: what came after it would never run on somebody's laptop.
    assert [script.SERVER in c.split() for c in todo] == [False] * 4 + [True]


def test_only_the_first_block_under_the_heading_counts(script):
    text = ("```bash\nmake no\n```\n## Run it\nNeeded: x\n\n```bash\n# first\n"
            "make a b   # say # it\n\n  make c\n```\n```bash\nmake no\n```\n"
            "## More\n```bash\nmake no\n```\n")
    assert script.commands(text) == ["make a b", "make c"]
    assert script.commands(text.replace("## Run it", "## Start")) == []
    assert script.commands("## Run it\nno block\n## More\n```bash\nmake no\n```\n") == []


def test_without_commands_it_does_not_say_good(script, clone):
    (clone / "README.md").write_text("## Start\n")
    assert script.main() == 2


# --- the commands -------------------------------------------------------------------------------

def test_all_good(script, clone, port):
    (clone / "dashboard.sh").write_text(f"exec {sys.executable} serves.py {port} 200")
    code, calls, said = result(script, clone, "make venv up", "make demo  # text", "make dashboard")
    assert (code, calls) == (0, ["venv up", "demo", "dashboard"])
    assert soon(lambda: free(port))
    assert "all good" in said and "not run" not in said and f"user id {os.getuid()}." in said
    assert re.search(r"^\| `make demo` \| 0 \| \d+ s \|", said, re.M)
    assert re.search(r"^All together \d+ s, -?\d+\.\d GB of disk used", said, re.M)


@pytest.mark.parametrize("exit_code", [1, 2, 137])
def test_it_stops_at_the_first_that_fails(script, clone, exit_code):
    (clone / "demo.sh").write_text(f"exit {exit_code}")
    code, calls, said = result(script, clone, "make up", "make demo", "make gold", "make dashboard")
    assert (code, calls) == (1, ["up", "demo"])
    assert "FAILED" in said and f"| `make demo` | {exit_code} |" in said
    assert said.count("not run") == 2


def test_a_command_that_hangs_is_killed_with_its_children(script, clone, monkeypatch):
    monkeypatch.setattr(script, "LIMIT_S", 1)
    (clone / "demo.sh").write_text("sleep 61.5 & echo $! > child; wait")
    code, calls, said = result(script, clone, "make demo", "make dashboard")
    assert (code, calls) == (1, ["demo"]) and "| `make demo` | killed |" in said
    child = int((clone / "child").read_text())
    assert soon(lambda: "sleep\x0061.5" not in cmdline(child))


# --- the server ---------------------------------------------------------------------------------

@pytest.mark.parametrize(("does", "why"), [
    ("exit 0", "ended before it answered"),                  # even with exit code 0
    ("exec sleep 60", "no answer after"),
    ("exec {python} serves.py {port} 503", "no answer after"),
    ("trap '' INT; {python} serves.py {port} 200", "after Ctrl+C")])
def test_a_server_that_is_not_good(script, clone, port, monkeypatch, does, why):
    monkeypatch.setattr(script, "ANSWER_S", 2 if "200" not in does else 30)
    monkeypatch.setattr(script, "STOP_S", 1)
    (clone / "dashboard.sh").write_text(does.format(python=sys.executable, port=port))
    code, _, said = result(script, clone, "make dashboard")
    assert code == 1 and "FAILED" in said and why in said
    assert soon(lambda: free(port))                          # nothing of it stays behind


def test_the_answer_of_somebody_else_does_not_count(script, clone, port):
    other = subprocess.Popen([sys.executable, clone / "serves.py", str(port), "200"],
                             stderr=subprocess.DEVNULL)
    try:
        while free(port):
            time.sleep(0.05)
        (clone / "calls").touch()
        code, calls, said = result(script, clone, "make dashboard")
        assert (code, calls) == (1, []) and "something else answers" in said
    finally:
        other.kill()
        other.wait()


# --- the workflow -------------------------------------------------------------------------------

def test_the_workflow():
    text = (FLOWS / "first-start.yml").read_text(encoding="utf-8")
    flow, ci = yaml.safe_load(text), yaml.safe_load((FLOWS / "ci.yml").read_text(encoding="utf-8"))
    assert flow["name"] == "first-start" and list(flow["jobs"]) == ["first-start"]
    assert flow[True] == {"push": {"branches": ["main", "v*"]}, "workflow_dispatch": None}
    assert flow["permissions"] == {"contents": "read"} and "secrets." not in text
    job = flow["jobs"]["first-start"]
    assert job["runs-on"] == ci["jobs"]["checks"]["runs-on"] and job["timeout-minutes"] == 45
    # The same pinned actions as ci.yml, and uv without its cache: nothing is there before.
    assert job["steps"][:2] == ci["jobs"]["checks"]["steps"][:2]
    assert job["steps"][1]["with"]["enable-cache"] is False
    assert job["steps"][2] == {"run": "python3 .github/first_start.py"}
    last = job["steps"][3]
    assert last["if"] == "failure()" and "docker ps -a\n" in last["run"]
    assert "docker logs --tail 80" in last["run"] and len(job["steps"]) == 4


def test_the_script_gives_up_before_github_does(script):
    """If the job's own limit came first, there would be no summary and no container's log."""
    assert script.LIMIT_S + script.STOP_S <= (45 - 4) * 60
