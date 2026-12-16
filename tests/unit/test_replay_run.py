"""e2e/replay_run.py: the wrapper's order of checks, settle and lease handling (D3.8)."""

from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path

import pytest

from e2e import replay_run as rr
from streaming import lease


class World:
    """A fake job + checkpoint. `states` are returned by read_state in turn (the last one
    repeats); a running job advances through `while_running` instead."""

    def __init__(self, states: list[rr.State], while_running: list[rr.State] | None = None,
                 running: bool = False, replay_exit: int = 0) -> None:
        self.states = list(states)
        self.while_running = list(while_running or [])
        self.running = running
        self.replay_exit = replay_exit
        self.calls: list[str] = []
        self.t = 0.0
        self.on_replay = None

    def read_state(self) -> rr.State:
        src = self.while_running if self.running and self.while_running else self.states
        return src.pop(0) if len(src) > 1 else src[0]

    def ops(self) -> rr.Ops:
        def start() -> None:
            self.calls.append("start")
            self.running = True

        def stop() -> None:
            self.calls.append("stop")
            self.running = False

        def replay(rid: str, v: int, reasons: Sequence[str]) -> tuple[int, str]:
            self.calls.append(f"replay {rid} v{v} {','.join(reasons)}")
            if self.on_replay:
                self.on_replay()
            line = json.dumps({"msg": "replay completed", "replay_id": rid})
            return self.replay_exit, "noise\n" + line + "\n"

        def sleep(s: float) -> None:
            self.t += s

        return rr.Ops(lambda: self.running, start, stop, self.read_state, replay, sleep,
                      lambda: self.t)


Q = rr.State("q", 5, 5, 5)          # quiescent
F = rr.State("q", 6, 5, 6)          # in flight (stop during a batch, control row written)


def _paths(tmp_path: Path) -> rr.Paths:
    (tmp_path / "ctl").mkdir()
    return rr.Paths(tmp_path / "cp", tmp_path / "ctl" / "silver_batches")


def test_quiescent_state_takes_the_lease_runs_and_releases(tmp_path: Path) -> None:
    w, paths = World([Q]), _paths(tmp_path)
    held = []
    w.on_replay = lambda: held.append(lease.read(paths.lease).holder)
    rep = rr.run("rp-1", 2, ["bad_enum"], w.ops(), paths)
    assert rep.exit_code == 0 and rep.refused is None and rep.settles == 0
    assert w.calls == ["replay rp-1 v2 bad_enum"]
    assert held == ["rp-1"]                       # the lease was held during the replay
    assert rep.lease == "released" and not paths.lease.exists()
    assert rep.replay == {"msg": "replay completed", "replay_id": "rp-1"}


def test_a_running_job_is_refused_before_anything(tmp_path: Path) -> None:
    w, paths = World([Q], running=True), _paths(tmp_path)
    rep = rr.run("rp-1", 2, ["bad_enum"], w.ops(), paths)
    assert rep.exit_code == 2 and "is running" in rep.refused
    assert w.calls == [] and not paths.lease.exists()


def test_a_batch_in_flight_is_settled_then_replayed(tmp_path: Path) -> None:
    done = rr.State("q", 6, 6, 6)
    w, paths = World([F, done], while_running=[F, done]), _paths(tmp_path)
    rep = rr.run("rp-1", 2, ["bad_enum"], w.ops(), paths)
    assert rep.exit_code == 0 and rep.settles == 1
    assert w.calls == ["start", "stop", "replay rp-1 v2 bad_enum"]
    assert w.t >= rr.STABLE_S                    # it waited for 20 s with no new batch
    assert [s["planned"] for s in rep.states] == [6, 6, 6]


def test_two_settles_that_leave_a_batch_in_flight_refuse(tmp_path: Path) -> None:
    w, paths = World([F], while_running=[rr.State("q", 6, 6, 6)]), _paths(tmp_path)
    rep = rr.run("rp-1", 2, ["bad_enum"], w.ops(), paths)
    assert rep.exit_code == 2 and rep.settles == 2 and "after 2 settles" in rep.refused
    assert w.calls == ["start", "stop", "start", "stop"] and not paths.lease.exists()


@pytest.mark.parametrize("state", [rr.State("q", 5, 5, 4), rr.State("q", 7, 5, 5),
                                   rr.State("q", 5, 5, None, txn_known=False),
                                   rr.State(None, None, None, None)],
                         ids=["T behind", "P two ahead", "T unknown", "no checkpoint"])
def test_abnormal_states_refuse_without_a_settle(tmp_path: Path, state: rr.State) -> None:
    w, paths = World([state]), _paths(tmp_path)
    rep = rr.run("rp-1", 2, ["bad_enum"], w.ops(), paths)
    assert rep.exit_code == 2 and rep.settles == 0 and w.calls == []
    assert not paths.lease.exists()


def test_a_held_lease_refuses(tmp_path: Path) -> None:
    w, paths = World([Q]), _paths(tmp_path)
    lease.acquire(paths.lease, "rp-0")
    rep = rr.run("rp-1", 2, ["bad_enum"], w.ops(), paths)
    assert rep.exit_code == 2 and "held by rp-0" in rep.refused and w.calls == []
    assert lease.read(paths.lease).holder == "rp-0"


def test_a_job_started_while_taking_the_lease_keeps_the_lease(tmp_path: Path) -> None:
    w, paths = World([Q]), _paths(tmp_path)
    ops = w.ops()
    answers = iter([False, True])
    ops.job_running = lambda: next(answers)
    rep = rr.run("rp-1", 2, ["bad_enum"], ops, paths)
    assert rep.exit_code == 2 and "started while taking the lease" in rep.refused
    assert lease.read(paths.lease).holder == "rp-1" and w.calls == []


def test_a_failed_replay_keeps_the_lease(tmp_path: Path) -> None:
    w, paths = World([Q], replay_exit=1), _paths(tmp_path)
    rep = rr.run("rp-1", 2, ["bad_enum"], w.ops(), paths)
    assert rep.exit_code == 1 and rep.lease.startswith("kept")
    assert lease.read(paths.lease).holder == "rp-1"


def test_before_replay_runs_while_the_lease_is_held(tmp_path: Path) -> None:
    w, paths = World([Q]), _paths(tmp_path)
    seen = []
    rr.run("rp-1", 2, ["bad_enum"], w.ops(), paths,
           before_replay=lambda: seen.append(lease.read(paths.lease).holder))
    assert seen == ["rp-1"]


def test_read_state_from_files(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    cp = paths.checkpoint
    (cp / "offsets").mkdir(parents=True)
    (cp / "commits").mkdir()
    (cp / "metadata").write_text('{"id":"q-1"}\n')
    for n in (0, 1):
        (cp / "offsets" / str(n)).write_text("x")
    (cp / "commits" / "0").write_text("x")
    log = paths.control / "_delta_log"
    log.mkdir(parents=True)
    (log / f"{0:020d}.json").write_text(json.dumps({"txn": {"appId": "q-1", "version": 1}}))
    s = rr.read_state(paths)
    assert (s.query_id, s.planned, s.committed, s.txn) == ("q-1", 1, 0, 1)
    assert s.in_flight and not s.quiescent


# --- slice 5 (D3.10): the same replay id after a crash takes its stale lease over ----------

def _stale(paths: rr.Paths, holder: str, pid: int | None = None) -> None:
    import socket
    import subprocess
    import sys

    if pid is None:
        proc = subprocess.Popen([sys.executable, "-c", "pass"])
        proc.wait()
        pid = proc.pid
    paths.lease.write_text(json.dumps({"holder": holder, "started_at": "x",
                                       "host": socket.gethostname(), "pid": pid}))


def test_a_stale_lease_of_the_same_id_is_taken_over_and_released(tmp_path: Path) -> None:
    w, paths = World([Q]), _paths(tmp_path)
    _stale(paths, "rp-1")
    ops = w.ops()
    ops.batch_running = lambda: False
    rep = rr.run("rp-1", 2, ["bad_enum"], ops, paths)
    assert rep.exit_code == 0 and rep.lease == "released"
    assert rep.takeover is not None and rep.takeover["stale"]["holder"] == "rp-1"
    assert w.calls == ["replay rp-1 v2 bad_enum"] and not paths.lease.exists()
    assert Path(rep.takeover["kept_as"]).exists()             # the stale lease is kept


@pytest.mark.parametrize("case", ["other id", "pid alive", "batch running", "default ops"])
def test_a_lease_that_is_not_ours_or_not_stale_refuses(tmp_path: Path, case: str) -> None:
    import os

    w, paths = World([Q]), _paths(tmp_path)
    _stale(paths, "rp-0" if case == "other id" else "rp-1",
           os.getpid() if case == "pid alive" else None)
    before = paths.lease.read_text()
    ops = w.ops()
    if case != "default ops":                         # the default never takes over
        ops.batch_running = lambda: case == "batch running"
    rep = rr.run("rp-1", 2, ["bad_enum"], ops, paths)
    assert rep.exit_code == 2 and w.calls == [] and rep.takeover is None
    assert paths.lease.read_text() == before
    assert sorted(f.name for f in paths.lease.parent.iterdir()
                  if f.name.startswith("writer.lease")) == ["writer.lease"]
