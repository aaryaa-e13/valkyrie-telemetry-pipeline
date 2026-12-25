"""smoke-faults' bad-first pair: the whole send order, played against a fake broker.

S5b.2 (docs/WHAT_BROKE.md) stopped on "P: offsets not contiguous": the harness released P's
second phase after B, C and A', so P's own offset range always held theirs. The unit tests
covered the pieces, never the sequence. Here the harness's own functions
(`send_pair_phase1`, `send_while_down`, `send`, `finish_pair`) run in order. The simulator
runs in this process with its real config, two-phase split and manifest. Only Kafka and
Docker are fakes: `_Broker` numbers the messages of each partition in arrival order.
"""

from __future__ import annotations

import argparse
import itertools
import queue
import threading
import zlib
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from common.manifest_reader import Manifest, load_manifest
from e2e import catchup
from e2e import smoke_faults as sf
from e2e.docker_ops import Result
from e2e.orchestrator import EXIT_CONTIGUITY, Abort
from simulator.config import load_config
from simulator.main import parse_args, run
from simulator.producer import DeliveryTracker

SEEDS = {"A": 1000, "B": 1001, "C": 1002, "P": 1004}
NAMES = {v: k for k, v in SEEDS.items()}
FIRST_OFFSET = 2800


class _Msg:
    def __init__(self, partition: int, offset: int) -> None:
        self._p, self._o = partition, offset

    def partition(self) -> int:
        return self._p

    def offset(self) -> int:
        return self._o


class _Broker:
    """Per-partition offsets in arrival order, and who wrote each one."""

    def __init__(self, partitions: int) -> None:
        self.partitions = partitions
        self.next = dict.fromkeys(range(partitions), FIRST_OFFSET)
        self.log: list[tuple[str, int | None]] = []        # (run or "stop", partition)

    def append(self, who: str, key: str) -> _Msg:
        p = zlib.crc32(key.encode()) % self.partitions     # by match id, as the simulator
        self.next[p] += 1
        self.log.append((who, p))
        return _Msg(p, self.next[p] - 1)

    @property
    def order(self) -> list[str]:
        return [k for k, _ in itertools.groupby(who for who, _ in self.log)]


class _Harness:
    """The fakes behind the harness's functions, and the manifests its sends wrote."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                 partitions: int) -> None:
        self.broker = broker = _Broker(partitions)
        self.dir, self.killed = tmp_path, 0
        # The harness takes B's and P's --start-time from the real clock; one second per
        # call keeps A's and A's second manifest (same seed) under different names.
        ticks, start = itertools.count(), datetime.now(UTC)
        self.clock: Callable[[], datetime] = lambda: start + timedelta(seconds=next(ticks))
        self.args = argparse.Namespace(manifest_dir=tmp_path, status_path=tmp_path / "s.json")
        self.phase1_ids: list[str] = []
        harness = self

        class Producer:
            who = "?"

            def __init__(self, *_: object) -> None:
                self.tracker, self.me = DeliveryTracker(), Producer.who

            def check_topic(self) -> int:
                return broker.partitions

            def topic_id(self) -> str:
                return "F_rleh6QQ-G9C3_3-lxn9w"

            def send(self, event: Any, value: bytes | None = None,
                     copy: str | None = None) -> None:
                self.tracker.on_delivery(event.event_id, event.match_id, None,
                                         broker.append(self.me, event.match_id),  # type: ignore[arg-type]
                                         copy=copy)

            def poll(self, timeout_s: float) -> None: ...

            def flush(self, timeout_s: float) -> int:
                return 0

        def simulate(config: str, seed: int, extra: list[str], gate: Any = None) -> int:
            argv = ["--config", config, "--seed", str(seed), "--manifest-dir", str(tmp_path),
                    "--format", "json", *extra]
            over = {k: v for k, v in vars(parse_args(argv)).items()
                    if k not in {"config", "dry_run", "two_phase"}}
            Producer.who = NAMES[seed]
            return run(load_config(config, env={}, overrides=over), clock=self.clock, gate=gate)

        class Gated:
            """GatedSend's interface; the two-phase run is a thread instead of a container."""

            def __init__(self, config: str, seed: int, extra: list[str], _: Path) -> None:
                self.seed = seed
                self.info: queue.Queue[dict[str, Any]] = queue.Queue()
                self.answer: queue.Queue[bool] = queue.Queue()
                self.code: int | None = None

                def gate(info: dict[str, Any]) -> bool:
                    self.info.put(info)
                    return self.answer.get(timeout=10)

                def body() -> None:
                    self.code = simulate(config, seed, extra, gate)

                self.thread = threading.Thread(target=body, daemon=True)
                self.thread.start()

            def wait_phase1(self) -> dict[str, Any]:
                info = self.info.get(timeout=10)
                harness.phase1_ids = list(info["event_ids"])
                return info

            def release(self) -> None:
                self.answer.put(True)

            def finish(self) -> Manifest:
                self.thread.join(timeout=10)
                assert self.code == 0
                return load_manifest(*tmp_path.glob(f"run_*_seed{self.seed}.json"))

            def kill(self) -> None:
                harness.killed += 1
                if self.thread.is_alive():
                    self.answer.put(False)
                    self.thread.join(timeout=10)

        monkeypatch.setattr("simulator.main.EventProducer", Producer)
        monkeypatch.setattr(sf, "GatedSend", Gated)
        monkeypatch.setattr(sf, "run_simulator", lambda config, seed, extra, *, stream: Result(
            simulate(config, seed, extra), "", ""))
        monkeypatch.setattr(sf, "stop_gracefully", lambda: broker.log.append(("stop", None)))
        monkeypatch.setattr(sf, "snapshot", lambda path: ({}, None))
        monkeypatch.setattr(sf, "current_version", lambda path: 1)
        monkeypatch.setattr(sf, "wait_for_bronze_rows", lambda v, n: None)
        monkeypatch.setattr(sf, "wait_for_silver", lambda args, first: None)
        monkeypatch.setattr(sf.fc, "live_rows", lambda path, cols: [
            {"dlq_key": f"id:{e}"} for e in self.phase1_ids])

    def until_the_stop(self) -> tuple[Manifest, Any]:
        """A, then P's first phase, with the job running (steps 1 and 1b)."""
        a = sf.send(SEEDS["A"], [], "A", self.dir)
        return a, sf.send_pair_phase1(SEEDS["P"], self.args, {})


@pytest.mark.parametrize("partitions", [1, 2, 6])
def test_every_run_of_the_pair_sequence_has_contiguous_offsets(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Path, partitions: int) -> None:
    h = _Harness(monkeypatch, tmp_path, partitions)
    a, gs = h.until_the_stop()
    b, c, a2, p = sf.send_while_down(SEEDS, gs, 0.0, h.args, sf.TINY)
    assert h.broker.order == ["A", "P", "stop", "P", "B", "C", "A"]
    assert p is not None and h.killed == 0
    runs = {"A": a, "P": p, "B": b, "C": c, "A'": a2}
    for name, m in runs.items():
        assert m.kafka_offsets, name
        assert catchup.check_contiguity(m.kafka_offsets) == [], name
    # The offsets are the broker's: together the five runs fill every partition, no gap.
    assert sum(r.count for m in runs.values() for r in (m.kafka_offsets or {}).values()) \
        == sum(n - FIRST_OFFSET for n in h.broker.next.values())
    # P: every bad copy in the first phase, every valid copy in the second.
    assert p.messages_delivered == 2 * p.events_delivered == 2 * len(h.phase1_ids)
    assert set(h.phase1_ids) == p.event_ids and a2.event_ids == a.event_ids


@pytest.mark.parametrize("partitions", [1, 2])
def test_the_order_of_s5b2_fails_the_same_check(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Path, partitions: int) -> None:
    """The old order (P's second phase after A'): B, C and A' pass, P aborts as it did
    live. It shows that the fake broker catches the mistake."""
    h = _Harness(monkeypatch, tmp_path, partitions)
    _, gs = h.until_the_stop()
    sf.send_while_down(SEEDS, None, 0.0, h.args, sf.TINY)        # stop, B, C, A'
    with pytest.raises(Abort, match="P: offsets not contiguous.*another producer") as exc:
        sf.finish_pair(gs)
    assert exc.value.code == EXIT_CONTIGUITY
    assert h.broker.order == ["A", "P", "stop", "B", "C", "A", "P"]


def test_without_the_pair_the_order_is_unchanged(monkeypatch: pytest.MonkeyPatch,
                                                 tmp_path: Path) -> None:
    h = _Harness(monkeypatch, tmp_path, 2)
    sf.send(SEEDS["A"], [], "A", tmp_path)
    assert sf.send_while_down(SEEDS, None, 0.0, h.args, sf.TINY)[3] is None
    assert h.broker.order == ["A", "stop", "B", "C", "A"]


def test_a_failure_while_down_ends_the_waiting_run(monkeypatch: pytest.MonkeyPatch,
                                                   tmp_path: Path) -> None:
    h = _Harness(monkeypatch, tmp_path, 2)
    _, gs = h.until_the_stop()

    def fail() -> None:
        raise Abort(2, "graceful stop failed")

    monkeypatch.setattr(sf, "stop_gracefully", fail)
    with pytest.raises(Abort, match="graceful stop failed"):
        sf.send_while_down(SEEDS, gs, 0.0, h.args, sf.TINY)
    assert h.killed == 1 and not gs.thread.is_alive() and gs.code == 130
