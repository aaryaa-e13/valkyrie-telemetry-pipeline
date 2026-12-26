"""LAKE in the Makefile: the warehouse and the maintenance commands both read it (D3.11, D6.4).

make only prints here. What it would run is then given to the real wrapper, on the fake lake of
test_maintenance_run.py with a backup beside it: no Docker, and never this folder's own data."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from e2e import maintenance_run as mr
from tests.unit.test_log_protection import add_metadata
from tests.unit.test_maintenance_run import SAVED, World, commit, lake, protect

ROOT = Path(__file__).resolve().parents[2]
MAINTENANCE = ("optimize", "vacuum-dry", "vacuum", "log-protect", "log-check")
WAREHOUSE = ("warehouse", "warehouse-load", "warehouse-build", "warehouse-rebuild")
COPIES = ("data/backup/20261225T180915Z-pre-avro/lake", "data/scratch/x/lake")


def command(target: str, *variables: str) -> list[str]:
    """The words of the last command that make would run. Settings of an outer make (`make
    test-unit LAKE=...`) would come through."""
    env = {k: v for k, v in os.environ.items()
           if k not in ("MAKEFLAGS", "MFLAGS", "MAKELEVEL", "LAKE")}
    out = subprocess.run(["make", "-n", "--no-print-directory", target, "CONFIRM=1", *variables],
                         cwd=ROOT, capture_output=True, text=True, check=True, env=env).stdout
    return out.replace("\\\n", " ").strip().splitlines()[-1].split()


def lakes(words: list[str]) -> list[str]:
    return [words[i + 1] for i, w in enumerate(words) if w == "--lake"]


@pytest.mark.parametrize("target", WAREHOUSE)
def test_the_warehouse_reads_the_live_lake_or_the_one_it_is_given(target: str) -> None:
    assert lakes(command(target)) == ["data/lake"]
    for copy in COPIES:
        assert lakes(command(target, f"LAKE={copy}")) == [copy]


@pytest.fixture
def world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> World:
    """data/lake and two copies of it, as `make lake-backup` leaves them."""
    paths, w = lake(tmp_path), World()
    add_metadata(paths)
    protect(paths)
    for copy in COPIES:
        folder = (tmp_path / copy).parent
        folder.mkdir(parents=True)
        for part in ("lake", "checkpoints", "status"):
            shutil.copytree(paths.data / part, folder / part)
    (tmp_path / "approved.json").write_text(json.dumps(
        {"saved_at": SAVED, "tables": {"control": {"eligible": True, "paths": []}}}))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(mr, "docker_ops", lambda _: w.ops())
    return w


def ask(target: str, capsys: Any, *variables: str) -> tuple[int, dict[str, Any]]:
    """Runs the wrapper with make's words: its exit code and its report."""
    words = command(target, "TABLES=control", "APPROVED=approved.json", *variables)
    code = mr.main(words[words.index("e2e.maintenance_run") + 1:])
    return code, json.loads(capsys.readouterr().out.strip().splitlines()[-1].split(" ", 1)[1])


@pytest.mark.parametrize("target", MAINTENANCE)
def test_maintenance_without_a_lake_works_on_the_live_lake(target: str, world: World,
                                                           capsys: Any) -> None:
    def vacuum(op: str) -> None:
        if op == "vacuum":
            commit(Path("data/lake/_control/silver_batches"), 1, None, op="VACUUM START")
            commit(Path("data/lake/_control/silver_batches"), 2, None, op="VACUUM END")

    world.on_job = vacuum
    code, report = ask(target, capsys)
    assert (code, report["lake"]) == (0, "data/lake"), report
    assert all(call.endswith(" /data/lake") for call in world.calls)
    assert bool(world.calls) is (target in ("optimize", "vacuum-dry", "vacuum"))


@pytest.mark.parametrize("copy", COPIES)
@pytest.mark.parametrize("target", MAINTENANCE)
def test_maintenance_with_a_copy_works_on_the_copy_only(target: str, copy: str, world: World,
                                                        capsys: Any) -> None:
    code, report = ask(target, capsys, f"LAKE={copy}")
    assert report["lake"] == copy
    assert all(call.endswith(f" /{copy}") for call in world.calls)
    if target == "vacuum":                 # by design: its safety rule reads the live lake
        assert code == 2 and "live lake only" in report["refused"] and not world.calls
    else:
        assert code == 0, report


@pytest.mark.parametrize("target", MAINTENANCE)
def test_the_live_lake_named_as_a_copy_is_still_refused(target: str, world: World,
                                                        capsys: Any) -> None:
    words = command(target, "TABLES=control", "APPROVED=approved.json", "LAKE=data/lake")
    code, said = mr.main(words[words.index("e2e.maintenance_run") + 1:]), capsys.readouterr()
    assert code == 2 and "not the live lake" in said.out + said.err and not world.calls
