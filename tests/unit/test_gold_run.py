"""Phase 3 slice 4: the `make gold` wrapper (e2e/gold_run.py) with a fake job."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
from dataclasses import asdict
from pathlib import Path

import pytest

from e2e import gold_run as gr
from streaming import lease


def _paths(tmp_path: Path) -> gr.Paths:
    control = tmp_path / "_control" / "silver_batches"
    control.mkdir(parents=True)
    return gr.Paths(control)


def _dead_pid() -> int:
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    proc.wait()
    return proc.pid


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


def test_a_gold_lease_whose_run_lives_is_busy_and_the_job_never_runs(tmp_path: Path) -> None:
    """The lease names this process, and it lives."""
    p = _paths(tmp_path)
    lease.acquire(p.gold_lease, "other")
    seen: list[str] = []
    rep = gr.run(_job(0, seen=seen), p, token="tok-1")
    assert (rep.exit_code, rep.status, rep.refused, seen) == (1, "busy", None, [])
    assert "held by other" in (rep.busy or "") and "gold-unlock" not in (rep.busy or "")
    assert lease.read(p.gold_lease).holder == "other"  # type: ignore[union-attr]


@pytest.mark.parametrize("replay, code, status", [
    ("its wrapper lives", 1, "busy"), ("only its container lives", 1, "busy"),
    ("crashed", 2, "refused"), ("crashed, containers unknown", 2, "refused"),
    ("on another host", 2, "refused"), ("crashed, a stranger has its number", 2, "refused")])
def test_a_held_writer_lease_stops_gold_and_the_gold_lease_is_removed(
        tmp_path: Path, replay: str, code: int, status: str) -> None:
    p = _paths(tmp_path)
    lease.acquire(p.writer_lease, "rp-7")
    if replay != "its wrapper lives":
        held = json.loads(p.writer_lease.read_text())
        held["pid"] = _dead_pid()
        if replay == "on another host":
            held.update(host="another", pid=os.getpid())
        if "stranger" in replay:                              # the laptop was off in between
            held.update(boot_id="the boot of yesterday", pid=os.getpid())
        p.writer_lease.write_text(json.dumps(held))
    seen: list[str] = []
    rep = gr.run(_job(0, seen=seen), p, token="tok-1", replay_running=None if "unknown" in replay
                 else lambda: replay == "only its container lives")
    assert (rep.exit_code, rep.status, seen) == (code, status, [])
    assert "writer lease held by rp-7" in (getattr(rep, status) or "")
    assert lease.read(p.gold_lease) is None and lease.read(p.writer_lease) is not None


def test_a_replay_that_began_while_the_job_started_is_busy_too(tmp_path: Path) -> None:
    """The job looks again, inside its container, and refuses; it cannot see who lives."""
    p = _paths(tmp_path)

    def job(token: str) -> tuple[int, str]:
        lease.acquire(p.writer_lease, "rp-8")
        return _job(2, "gold refused")(token)

    rep = gr.run(job, p, token="tok-1")
    assert (rep.exit_code, rep.status, rep.gold_exit, rep.lease) == (1, "busy", 2, "released")
    assert "rp-8" in (rep.busy or "") and lease.read(p.gold_lease) is None


def test_a_job_refusal_releases_a_failure_keeps_the_lease(tmp_path: Path) -> None:
    p = _paths(tmp_path)
    rep = gr.run(_job(2, "gold refused"), p, token="tok-1")
    assert (rep.exit_code, rep.lease, rep.status) == (2, "released", "refused")
    rep = gr.run(_job(1, "gold failed"), p, token="tok-2")
    assert (rep.exit_code, rep.status) == (1, "failed") and rep.lease.startswith("kept")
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

def _stale(p: gr.Paths, pid: int | None = None, host: str | None = None) -> None:
    p.gold_lease.write_text(json.dumps({
        "holder": "gold-old", "started_at": "x", "host": host or socket.gethostname(),
        "pid": _dead_pid() if pid is None else pid}))


def test_a_stale_gold_lease_is_taken_over_and_the_job_runs(tmp_path: Path) -> None:
    p = _paths(tmp_path)
    _stale(p)
    seen: list[str] = []
    rep = gr.run(_job(0, seen=seen), p, token="tok-2", gold_running=lambda: False)
    assert (rep.exit_code, rep.lease, seen) == (0, "released", ["tok-2"])
    assert rep.takeover is not None and rep.takeover["stale"]["holder"] == "gold-old"
    assert lease.read(p.gold_lease) is None and Path(rep.takeover["kept_as"]).exists()


def test_a_stranger_with_the_dead_runs_number_does_not_stop_gold(tmp_path: Path) -> None:
    """After a power cut: yesterday's lease, and its number belongs to a new process. Before D7.4c
    the answer was "busy", every night (found by the mentor)."""
    p = _paths(tmp_path)
    mine = lease.acquire(p.gold_lease, "gold-old")
    p.gold_lease.write_text(json.dumps({**asdict(mine), "boot_id": "the boot of yesterday"}))
    asked: list[str] = []
    rep = gr.run(_job(0), p, token="tok-2", gold_running=lambda: False,
                 stop_container=lambda token: bool(asked.append(token)))
    assert (rep.exit_code, rep.lease, asked) == (0, "released", ["gold-old"])
    assert rep.takeover is not None and rep.takeover["stale"]["pid"] == os.getpid()


@pytest.mark.parametrize("case, code, status", [
    ("pid alive", 1, "busy"), ("gold running", 1, "busy"), ("unknown", 2, "refused"),
    ("another host", 2, "refused"), ("unreadable", 2, "refused")])
def test_a_gold_lease_that_is_not_stale_is_never_taken_over(tmp_path: Path, case: str, code: int,
                                                            status: str) -> None:
    p = _paths(tmp_path)
    _stale(p, os.getpid() if case in ("pid alive", "another host") else None,
           "another" if case == "another host" else None)
    if case == "unreadable":
        p.gold_lease.write_text("gold-old, but no JSON")
    seen: list[str] = []
    running = None if case == "unknown" else (lambda: case == "gold running")
    rep = gr.run(_job(0, seen=seen), p, token="tok-2", gold_running=running)
    assert (rep.exit_code, rep.status, seen, rep.takeover) == (code, status, [], None)
    assert "gold-old" in p.gold_lease.read_text()
    assert ("gold-unlock" in (rep.refused or "")) == (status == "refused")


@pytest.mark.parametrize("case, stopped", [
    ("dead", ["gold-old"]), ("pid alive", []), ("another host", []), ("unreadable", [])])
def test_only_the_container_of_a_provably_dead_run_is_stopped(tmp_path: Path, case: str,
                                                              stopped: list[str]) -> None:
    """Exactly that run's, by its token (D7.4b). Afterwards its lease is stale and is taken over."""
    p = _paths(tmp_path)
    _stale(p, os.getpid() if case == "pid alive" else None,
           "another" if case == "another host" else None)
    if case == "unreadable":
        p.gold_lease.write_text("gold-old, but no JSON")
    asked: list[str] = []
    seen: list[str] = []

    def stop(token: str) -> bool:
        asked.append(token)
        return True

    rep = gr.run(_job(0, seen=seen), p, token="tok-2", stop_container=stop,
                 gold_running=lambda: not asked)       # it runs until somebody stops it
    assert asked == stopped
    assert (rep.exit_code, rep.stopped, seen) == (
        (0, "gold-old", ["tok-2"]) if stopped else (1, None, []))


def test_nothing_is_stopped_if_the_dead_run_has_no_container(tmp_path: Path) -> None:
    p = _paths(tmp_path)
    assert gr.stop_what_a_dead_run_left(p, lambda _: True) is None                  # no lease
    _stale(p)
    assert gr.stop_what_a_dead_run_left(p, lambda _: False) is None                 # no container
    assert gr.stop_what_a_dead_run_left(p, lambda _: True) == "gold-old"
    assert p.gold_lease.exists()                 # the next run needs it: it resumes from there


def test_a_lease_that_vanishes_during_the_look_was_a_run_that_ended(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    p = _paths(tmp_path)
    _stale(p)

    def takeover(*_: object, **__: object) -> None:
        p.gold_lease.unlink()
        raise lease.LeaseHeldError("vanished during the takeover")

    monkeypatch.setattr(lease, "take_over_stale", takeover)
    rep = gr.run(_job(0), p, token="tok-2", gold_running=lambda: False)
    assert (rep.exit_code, rep.status) == (1, "busy")


def test_make_gold_can_stop_a_dead_runs_container(monkeypatch: pytest.MonkeyPatch) -> None:
    """The other tests hand their own functions in; this one looks at the real ones."""
    given: dict[str, object] = {}

    def run(_: object, __: object, **named: object) -> gr.Report:
        given.update(named)
        return gr.Report("tok-1")

    monkeypatch.setattr(gr, "run", run)
    assert gr.main([]) == 0
    assert given == {"gold_running": gr.docker_gold_running,
                     "replay_running": gr.docker_replay_running,
                     "stop_container": gr.docker_stop_container}
