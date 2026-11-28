"""streaming/lease.py: the writer lease (D3.8, slice 3 plan 3.4)."""

from __future__ import annotations

import json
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
                                         "host": got.host, "pid": got.pid}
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
