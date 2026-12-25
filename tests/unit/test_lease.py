"""streaming/lease.py: the writer lease (D3.8, slice 3 plan 3.4)."""

from __future__ import annotations

import dataclasses
import json
import os
import shutil
import socket
import subprocess
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest

from streaming import lease
from streaming.config import SilverJobConfig

T = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)


def test_acquire_writes_the_holder_and_a_second_acquire_is_refused(tmp_path: Path) -> None:
    p = tmp_path / "writer.lease"
    got = lease.acquire(p, "rp-1", now=T)
    assert json.loads(p.read_text()) == {"holder": "rp-1", "started_at": got.started_at,
                                         "host": got.host, "pid": got.pid,
                                             "boot_id": got.boot_id, "pid_started": got.pid_started}
    assert got.started_at == "2026-11-28T12:00:00.000+00:00"
    with pytest.raises(lease.LeaseHeldError, match="held by rp-1"):
        lease.acquire(p, "rp-2")
    assert lease.read(p) == got          # the refused call changed nothing


def test_refuse_if_held(tmp_path: Path) -> None:
    p = tmp_path / "writer.lease"
    lease.refuse_if_held(p)              # absent: fine
    lease.acquire(p, "rp-1")
    with pytest.raises(lease.LeaseHeldError, match="writer lease held by rp-1"):
        lease.refuse_if_held(p)


def test_an_unreadable_file_still_counts_as_held(tmp_path: Path) -> None:
    p = tmp_path / "writer.lease"
    p.write_text("not json")
    with pytest.raises(lease.LeaseHeldError, match="unreadable lease"):
        lease.refuse_if_held(p)
    with pytest.raises(lease.LeaseHeldError):
        lease.acquire(p, "rp-1")


def test_check_held_by_and_release(tmp_path: Path) -> None:
    p = tmp_path / "writer.lease"
    with pytest.raises(lease.LeaseError, match="not held"):
        lease.check_held_by(p, "rp-1")
    lease.acquire(p, "rp-1")
    assert lease.check_held_by(p, "rp-1").holder == "rp-1"
    with pytest.raises(lease.LeaseHeldError, match="not by rp-2"):
        lease.check_held_by(p, "rp-2")
    with pytest.raises(lease.LeaseHeldError):
        lease.release(p, "rp-2")         # someone else's lease is never removed
    assert p.exists()
    lease.release(p, "rp-1")
    assert not p.exists()
    with pytest.raises(lease.LeaseError):
        lease.release(p, "rp-1")


def test_force_release(tmp_path: Path) -> None:
    p = tmp_path / "writer.lease"
    assert lease.force_release(p) is None
    lease.acquire(p, "rp-1")
    assert lease.force_release(p).holder == "rp-1"
    assert not p.exists()


def test_a_blank_holder_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        lease.acquire(tmp_path / "writer.lease", "  ")


def test_config_default_and_env(tmp_path: Path) -> None:
    assert SilverJobConfig().lease_path == "/data/lake/_control/writer.lease"
    c = SilverJobConfig.from_env({"SILVER_CONTROL_PATH": str(tmp_path / "c" / "ctl")})
    assert c.lease_path == str(tmp_path / "c" / "writer.lease")
    c = SilverJobConfig.from_env({"WRITER_LEASE_PATH": str(tmp_path / "x.lease")})
    assert c.lease_path == str(tmp_path / "x.lease")


# --- slice 5 (D3.10): taking over a provably stale lease ------------------------------------

def _dead_pid() -> int:
    import subprocess
    import sys

    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    proc.wait()
    return proc.pid


def _write(p: Path, holder: str, pid: int, host: str | None = None) -> lease.Lease:
    import socket

    lz = lease.Lease(holder, "2026-12-11T07:00:00.000+00:00", host or socket.gethostname(),
                     pid)
    p.write_text(json.dumps({"holder": lz.holder, "started_at": lz.started_at,
                             "host": lz.host, "pid": lz.pid}))
    return lz


def test_pid_alive() -> None:
    import os

    assert lease.pid_alive(os.getpid()) and lease.pid_alive(-1) and lease.pid_alive(0)
    assert not lease.pid_alive(_dead_pid())


def test_the_lease_says_who_its_owner_is(tmp_path: Path) -> None:
    """The number, the boot and the start of the process (D7.4c)."""
    p = tmp_path / "gold.lease"
    got = lease.acquire(p, "gold-1")
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    assert (got.pid, got.boot_id) == (os.getpid(), boot)
    assert got.pid_started is not None and got.pid_started == lease.process_start(os.getpid())
    assert lease.read(p) == got and lease.owner_alive(got)


@pytest.mark.parametrize("what", ["boot_id", "pid_started"])
def test_a_stranger_with_the_dead_owners_number(tmp_path: Path, what: str) -> None:
    """After a power cut the numbers start again from the bottom (found by the mentor)."""
    p = tmp_path / "gold.lease"
    mine = lease.acquire(p, "gold-yesterday")                # our own process plays the stranger
    other = {"boot_id": "another-boot", "pid_started": (mine.pid_started or 0) - 1}[what]
    p.write_text(json.dumps({**dataclasses.asdict(mine), what: other}))
    held = lease.read(p)
    assert held is not None and lease.pid_alive(held.pid) and not lease.owner_alive(held)
    t = lease.take_over_stale(p, "gold-today", service_running=lambda: False)
    assert (t.stale, t.new.holder) == (held, "gold-today")


def test_what_cannot_be_known_never_proves_a_death(monkeypatch: pytest.MonkeyPatch) -> None:
    here, pid = socket.gethostname(), os.getpid()
    old = lease.Lease("gold-1", "x", here, pid)                           # from before D7.4c
    assert lease.owner_alive(old) and lease.owner_alive(dataclasses.replace(old, pid=-1))
    assert not lease.owner_alive(dataclasses.replace(old, pid=_dead_pid()))
    full = dataclasses.replace(old, boot_id="another-boot", pid_started=1)
    assert not lease.owner_alive(full)
    monkeypatch.setattr(lease, "boot_id", lambda: None)                   # /proc is not readable
    monkeypatch.setattr(lease, "process_start", lambda _: None)
    assert lease.owner_alive(full)


def test_the_start_of_a_process_with_a_strange_name(tmp_path: Path) -> None:
    """Field 2 of its `stat` is the name, and that may hold blanks and brackets."""
    name = tmp_path / "a) 1 (b"
    name.symlink_to(shutil.which("sleep") or "/bin/sleep")
    before = lease.process_start(os.getpid())
    with subprocess.Popen([name, "30"]) as proc:
        try:
            end = time.monotonic() + 5
            while "a) 1 (b" not in Path(f"/proc/{proc.pid}/stat").read_text():
                assert time.monotonic() < end
                time.sleep(0.01)
            began = lease.process_start(proc.pid)
            uptime_s = float(Path("/proc/uptime").read_text().split()[0])
        finally:
            proc.kill()
    assert before is not None and began is not None and began >= before
    assert abs(began / os.sysconf("SC_CLK_TCK") - uptime_s) < 6           # it started just now
    assert lease.process_start(proc.pid) is None


@pytest.fixture
def zombie() -> Iterator[int]:
    """A process that has ended, and whose parent (this one) has not looked at it yet: its number is
    still there, and `kill -0` finds it."""
    pid = os.fork()
    if pid == 0:
        os._exit(0)
    end = time.monotonic() + 5
    while Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] != "Z":
        assert time.monotonic() < end
        time.sleep(0.01)
    yield pid
    os.waitpid(pid, 0)


def test_an_owner_that_ended_but_is_not_cleared_away_is_gone(tmp_path: Path, zombie: int) -> None:
    """A lease with everything that fits: number, boot and start. Only its state says it (D5.1)."""
    os.kill(zombie, 0)                                                 # it "exists"
    p = tmp_path / "gold.lease"
    mine = lease.acquire(p, "gold-dead")
    p.write_text(json.dumps({**dataclasses.asdict(mine), "pid": zombie,
                             "pid_started": lease.process_start(zombie)}))
    held = lease.read(p)
    assert held is not None and held.pid_started is not None
    assert not lease.pid_alive(zombie) and not lease.owner_alive(held)
    t = lease.take_over_stale(p, "gold-next", service_running=lambda: False)
    assert (t.stale, t.new.holder) == (held, "gold-next")


def test_a_stale_lease_is_renamed_aside_and_a_new_one_created(tmp_path: Path) -> None:
    p = tmp_path / "writer.lease"
    stale = _write(p, "rp-1", _dead_pid())
    t = lease.take_over_stale(p, "rp-1", expect_holder="rp-1", service_running=lambda: False,
                              now=T)
    assert t.stale == stale and t.new.holder == "rp-1" and lease.read(p) == t.new
    kept = Path(t.kept_as)
    assert kept.parent == tmp_path and kept.name.startswith("writer.lease.stale-20261128T")
    assert lease.read(kept) == stale                  # kept as evidence, never deleted


@pytest.mark.parametrize("case", ["other holder", "other host", "pid alive", "pid unknown",
                                  "container running", "unreadable", "absent"])
def test_a_lease_that_is_not_provably_stale_is_left_alone(tmp_path: Path, case: str) -> None:
    import os

    p = tmp_path / "gold.lease"
    running = case == "container running"
    if case == "unreadable":
        p.write_text("not json")
    elif case != "absent":
        pid = {"pid alive": os.getpid(), "pid unknown": -1}.get(case, _dead_pid())
        _write(p, "rp-0" if case == "other holder" else "rp-1", pid,
               "elsewhere" if case == "other host" else None)
    before = p.read_text() if p.exists() else None
    with pytest.raises(lease.LeaseError):
        lease.take_over_stale(p, "rp-1", expect_holder="rp-1",
                              service_running=lambda: running)
    assert (p.read_text() if p.exists() else None) == before
    assert sorted(f.name for f in tmp_path.iterdir()) == ([] if case == "absent"
                                                          else ["gold.lease"])


def test_any_holder_without_expect_holder(tmp_path: Path) -> None:
    p = tmp_path / "gold.lease"
    _write(p, "gold-20261211T070000Z-1", _dead_pid())
    t = lease.take_over_stale(p, "gold-new", service_running=lambda: False)
    assert lease.read(p).holder == "gold-new"  # type: ignore[union-attr]
    assert t.stale.holder == "gold-20261211T070000Z-1"


def test_a_lease_replaced_during_the_takeover_is_put_back(tmp_path: Path,
                                                          monkeypatch: pytest.MonkeyPatch
                                                          ) -> None:
    """Between the judgement and the rename another process put a NEW lease in place:
    the rename moves the new lease; it is linked back and the takeover refuses."""
    import os

    p = tmp_path / "writer.lease"
    _write(p, "rp-1", _dead_pid())
    real_rename = os.rename

    def racing_rename(src: object, dst: object) -> None:
        _write(p, "rp-1", os.getpid())                # a live taker won meanwhile
        real_rename(src, dst)                         # type: ignore[arg-type]

    monkeypatch.setattr(lease.os, "rename", racing_rename)
    with pytest.raises(lease.LeaseHeldError, match="changed during the takeover"):
        lease.take_over_stale(p, "rp-1", expect_holder="rp-1", service_running=lambda: False)
    assert lease.read(p).pid == os.getpid()  # type: ignore[union-attr]
