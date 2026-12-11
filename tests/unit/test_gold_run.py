"""Phase 3 slice 4: the `make gold` wrapper (e2e/gold_run.py) with a fake job."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from e2e import gold_run as gr
from streaming import lease


def _paths(tmp_path: Path) -> gr.Paths:
    control = tmp_path / "_control" / "silver_batches"
    control.mkdir(parents=True)
    return gr.Paths(control)


def _job(code: int, msg: str = "gold completed", seen: list[str] | None = None):  # noqa: ANN202
    def run(token: str) -> tuple[int, str]:
        if seen is not None:
            seen.append(token)
        return code, "noise\n" + json.dumps({"msg": msg, "run_id": 3}) + "\n" + json.dumps(
            {"msg": "gold memory", "jvm_heap_peak_bytes": 1})
    return run


def test_a_run_holds_the_lease_while_the_job_runs_and_removes_it(tmp_path: Path) -> None:
    p = _paths(tmp_path)
    held: list[str | None] = []

    def job(token: str) -> tuple[int, str]:
        lz = lease.read(p.gold_lease)
        held.append(lz.holder if lz else None)
        return _job(0)(token)

    rep = gr.run(job, p, token="tok-1")
    assert (rep.exit_code, rep.lease, held) == (0, "released", ["tok-1"])
    assert rep.gold == {"msg": "gold completed", "run_id": 3}
    assert lease.read(p.gold_lease) is None


def test_a_held_gold_lease_is_refused_and_the_job_never_runs(tmp_path: Path) -> None:
    p = _paths(tmp_path)
    lease.acquire(p.gold_lease, "other")
    seen: list[str] = []
    rep = gr.run(_job(0, seen=seen), p, token="tok-1")
    assert rep.exit_code == 2 and "held by other" in (rep.refused or "") and seen == []
    assert lease.read(p.gold_lease).holder == "other"  # type: ignore[union-attr]


def test_a_held_writer_lease_is_refused_and_the_gold_lease_is_removed(tmp_path: Path) -> None:
    p = _paths(tmp_path)
    lease.acquire(p.writer_lease, "rp-7")
    seen: list[str] = []
    rep = gr.run(_job(0, seen=seen), p, token="tok-1")
    assert rep.exit_code == 2 and seen == []
    assert "writer lease held by rp-7" in (rep.refused or "")
    assert lease.read(p.gold_lease) is None and lease.read(p.writer_lease) is not None


def test_a_job_refusal_releases_a_failure_keeps_the_lease(tmp_path: Path) -> None:
    p = _paths(tmp_path)
    rep = gr.run(_job(2, "gold refused"), p, token="tok-1")
    assert (rep.exit_code, rep.lease) == (2, "released")
    rep = gr.run(_job(1, "gold failed"), p, token="tok-2")
    assert rep.exit_code == 1 and rep.lease.startswith("kept")
    assert lease.read(p.gold_lease).holder == "tok-2"  # type: ignore[union-attr]
    assert gr.unlock(p, confirm=False) == 2
    assert gr.unlock(p, confirm=True) == 0 and lease.read(p.gold_lease) is None


def test_the_lease_files_are_where_the_job_looks() -> None:
    from streaming.config import GoldJobConfig, SilverJobConfig

    host = gr.Paths()
    job = GoldJobConfig(SilverJobConfig())
    assert host.gold_lease.as_posix() == "data" + job.gold_lease_path.removeprefix("/data")
    assert host.writer_lease.as_posix() == "data" + job.silver.lease_path.removeprefix(
        "/data")


# --- slice 5 (D3.10): a crashed run's stale gold lease is taken over ------------------------

def _stale(p: gr.Paths, pid: int | None = None) -> None:
    import socket
    import subprocess
    import sys

    if pid is None:
        proc = subprocess.Popen([sys.executable, "-c", "pass"])
        proc.wait()
        pid = proc.pid
    p.gold_lease.write_text(json.dumps({"holder": "gold-old", "started_at": "x",
                                        "host": socket.gethostname(), "pid": pid}))


def test_a_stale_gold_lease_is_taken_over_and_the_job_runs(tmp_path: Path) -> None:
    p = _paths(tmp_path)
    _stale(p)
    seen: list[str] = []
    rep = gr.run(_job(0, seen=seen), p, token="tok-2", gold_running=lambda: False)
    assert (rep.exit_code, rep.lease, seen) == (0, "released", ["tok-2"])
    assert rep.takeover is not None and rep.takeover["stale"]["holder"] == "gold-old"
    assert lease.read(p.gold_lease) is None and Path(rep.takeover["kept_as"]).exists()


@pytest.mark.parametrize("case", ["pid alive", "gold running", "unknown"])
def test_a_gold_lease_that_is_not_stale_is_refused(tmp_path: Path, case: str) -> None:
    import os

    p = _paths(tmp_path)
    _stale(p, os.getpid() if case == "pid alive" else None)
    seen: list[str] = []
    running = None if case == "unknown" else (lambda: case == "gold running")
    rep = gr.run(_job(0, seen=seen), p, token="tok-2", gold_running=running)
    assert rep.exit_code == 2 and seen == [] and rep.takeover is None
    assert lease.read(p.gold_lease).holder == "gold-old"  # type: ignore[union-attr]
    assert "gold-unlock" in (rep.refused or "")
