"""Our images run with the id of whoever runs make, so their containers may write into that person's
./data (D10.10). No Docker here: make prints, and the Dockerfiles' own shell lines run with
stand-ins for `useradd` and `chown`. The laptop's id is 1000, and so is the default. So the tests
use other ids too: with 1000 alone a forgotten id would look right."""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path

import pytest
import yaml

from monitoring import service

ROOT = Path(__file__).resolve().parents[2]
BUILDS = {name: s["build"] for name, s in yaml.safe_load(
    (ROOT / "docker-compose.yml").read_text(encoding="utf-8"))["services"].items() if "build" in s}
DOCKERFILES = sorted(p.relative_to(ROOT).as_posix() for p in ROOT.glob("docker/**/Dockerfile*"))


def stand_in(folder: Path, name: str, text: str) -> str:
    """A PATH on which `name` is our own small script."""
    (folder / name).write_text(f"#!/bin/bash\n{text}\n")
    (folder / name).chmod(0o755)
    return f"{folder}:{os.environ['PATH']}"


@pytest.mark.parametrize(("command", "env", "uid"), [
    ((), {}, "1001"), ((), {"APP_UID": "7"}, "1001"), (("APP_UID=1002",), {}, "1002")])
def test_make_gives_its_own_id_to_every_command(tmp_path, command, env, uid):
    """A left-over APP_UID in the shell does not count; one behind `make` does."""
    path = stand_in(tmp_path, "id", 'test "$*" = -u && echo 1001')
    clean = {k: v for k, v in os.environ.items() if k not in ("APP_UID", "MAKEFLAGS", "MAKELEVEL")}
    out = subprocess.run(["make", "--no-print-directory", "-f", str(ROOT / "Makefile"), "--eval",
                          'probe: ; @echo "[$$APP_UID]"', "probe", *command], cwd=tmp_path,
                         env={**clean, **env, "PATH": path}, text=True, capture_output=True,
                         check=True).stdout
    assert out.strip() == f"[{uid}]"


def test_every_image_that_we_build_gets_the_id():
    assert {b["dockerfile"] for b in BUILDS.values()} == set(DOCKERFILES) and len(DOCKERFILES) == 3
    for name, build in BUILDS.items():
        assert build.get("args") == {"APP_UID": "${APP_UID:-1000}"}, name


@pytest.mark.parametrize("file", DOCKERFILES)
@pytest.mark.parametrize("uid", ["1000", "1001", "0", "1250001234"])
def test_the_container_runs_with_that_id(tmp_path, file, uid):
    head, _, tail = (ROOT / file).read_text(encoding="utf-8").partition("\nARG APP_UID=1000\n")
    assert "USER" not in re.findall(r"^\w+", head, re.M)
    assert re.findall(r"^USER (.*)$", tail, re.M) == ["${APP_UID}"]
    note = f'echo "${{0##*/}} $*" >> {tmp_path}/calls'
    for name in ("useradd", "mkdir", "chown"):
        path = stand_in(tmp_path, name, note)
    (tmp_path / "calls").touch()
    for line in re.findall(r"^RUN (.*)$", tail, re.M):
        subprocess.run(["/bin/sh", "-c", line], check=True, env={"PATH": path, "APP_UID": uid})
    wanted = [] if uid == "0" else [f"useradd --no-log-init --uid {uid} --create-home appuser"]
    if "simulator" in file:                               # it writes the manifests
        wanted += ["mkdir -p /app/manifests", f"chown {uid} /app/manifests"]
    assert (tmp_path / "calls").read_text().splitlines() == wanted


@pytest.mark.parametrize(("env", "uid"), [({}, "1001"), ({"APP_UID": "1002"}, "1002")])
def test_the_monitoring_builds_with_our_id_without_make_too(tmp_path, monkeypatch, env, uid):
    path = stand_in(tmp_path, "docker", f'echo "$APP_UID $*" > {tmp_path}/calls')
    monkeypatch.delenv("APP_UID", raising=False)
    for name, value in {**env, "PATH": path}.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(service.os, "getuid", lambda: 1001)
    service.compose("up", "--build")
    assert (tmp_path / "calls").read_text() == f"{uid} compose --profile monitoring up --build\n"


def test_nothing_else_of_ours_builds_an_image():
    """Airflow, the smokes and the chaos rounds start containers without make's id. That is right
    as long as they take images that are there already."""
    found = set()
    for folder in ("airflow", "bench", "dashboard", "e2e", "monitoring", "warehouse"):
        for file in (ROOT / folder).rglob("*.py"):
            if re.search(r"--build\b|\"docker\", \"build\"", file.read_text(encoding="utf-8")):
                found.add(file.relative_to(ROOT).as_posix())
    assert found == {"monitoring/service.py"}
