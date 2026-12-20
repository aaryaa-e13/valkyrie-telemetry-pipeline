"""A stop during the job's start-up exits 0 (Phase 4 slice 4, D4.3).

The start-up steps are fakes; the signals are real. `signal.raise_signal` runs the Python
handler before it returns, so a signal raised inside a fake step arrives while that step
is in progress, as `docker stop`'s SIGTERM does during a Py4J call. The fake step then
goes on and finishes, as the real one does. Without a handler installed, SIGTERM would end
this test process and SIGINT would raise KeyboardInterrupt.
"""

from __future__ import annotations

import logging
import signal
import subprocess
import sys
from collections.abc import Iterator
from typing import Any

import pytest

from streaming import lease, pipeline
from streaming.pipeline import STEPS, StopRequest, jvm_gone, start_and_supervise
from streaming.start_guard import BronzeStartupError

SIGNALS = (signal.SIGTERM, signal.SIGINT)


class FakeQuery:
    """A started query: the supervise loop polls it until a stop or a failure."""

    def __init__(self, name: str, steps: FakeSteps) -> None:
        self.name = name
        self.isActive = True
        self.steps = steps
        self.polls = 0
        self._exception: Exception | None = None

    def awaitTermination(self, timeout: float) -> None:
        self.polls += 1
        self.steps.calls.append(f"poll {self.name}")
        if self.polls == self.steps.stop_after_polls:
            signal.raise_signal(self.steps.sig)          # a stop after start-up
        if self.polls == self.steps.fail_after_polls:
            self._exception = RuntimeError("bronze broke")
            self.isActive = False

    def exception(self) -> Exception | None:
        return self._exception

    def stop(self) -> None:
        self.isActive = False
        self.steps.calls.append(f"stop {self.name}")


class FakeSteps:
    """The six start-up steps. `signal_in`: raise `sig` while that step runs, then finish
    it. `raise_in`: raise `error` from that step (after the signal, if both)."""

    lease_path = "/data/lake/_control/writer.lease"

    def __init__(self, *, signal_in: str | None = None, sig: int = signal.SIGTERM,
                 raise_in: str | None = None, error: Exception | None = None,
                 stop_after_polls: int | None = None,
                 fail_after_polls: int | None = None) -> None:
        self.signal_in, self.sig = signal_in, sig
        self.raise_in, self.error = raise_in, error
        self.stop_after_polls, self.fail_after_polls = stop_after_polls, fail_after_polls
        self.calls: list[str] = []
        self.handlers_at_lease_check: tuple[Any, Any] | None = None
        self.queries: list[FakeQuery] = []

    def _run(self, name: str) -> None:
        self.calls.append(name)
        if name == self.signal_in:
            signal.raise_signal(self.sig)
            self.calls.append(f"{name}: went on")
        if name == self.raise_in:
            assert self.error is not None
            raise self.error

    def check_lease(self) -> None:
        self.handlers_at_lease_check = (signal.getsignal(signal.SIGTERM),
                                        signal.getsignal(signal.SIGINT))
        self._run(STEPS[0])

    def start_jvm(self) -> None:
        self._run(STEPS[1])

    def prepare_bronze(self) -> str:
        self._run(STEPS[2])
        return "resume"

    def prepare_silver(self) -> str:
        self._run(STEPS[3])
        return "resume"

    def _start(self, step: str, name: str) -> FakeQuery:
        self._run(step)
        q = FakeQuery(name, self)
        self.queries.append(q)
        return q

    def start_bronze(self) -> FakeQuery:
        return self._start(STEPS[4], "bronze")

    def start_silver(self) -> FakeQuery:
        return self._start(STEPS[5], "silver")

    def stop_jvm(self) -> None:
        self.calls.append("stop JVM")


@pytest.fixture(autouse=True)
def _keep_handlers() -> Iterator[None]:
    """Each test starts and ends with this process's own handlers."""
    before = {s: signal.getsignal(s) for s in SIGNALS}
    yield
    for s, h in before.items():
        signal.signal(s, h)


def _records(caplog: pytest.LogCaptureFixture, msg: str) -> list[dict[str, Any]]:
    return [r.fields for r in caplog.records if r.getMessage() == msg]   # type: ignore[attr-defined]


def _ran(steps: FakeSteps) -> list[str]:
    return [c for c in steps.calls if c in STEPS]


def test_the_handlers_are_installed_before_the_lease_check() -> None:
    steps = FakeSteps(signal_in=STEPS[0])
    before = {s: signal.getsignal(s) for s in SIGNALS}
    assert start_and_supervise(steps, poll_s=0) == 0
    assert steps.handlers_at_lease_check is not None
    for h in steps.handlers_at_lease_check:
        assert isinstance(getattr(h, "__self__", None), StopRequest)
    # ... and the earlier handlers are back afterwards.
    assert {s: signal.getsignal(s) for s in SIGNALS} == before


@pytest.mark.parametrize("sig", SIGNALS, ids=["SIGTERM", "SIGINT"])
@pytest.mark.parametrize("at", range(5), ids=list(STEPS[:5]))
def test_a_stop_during_a_start_up_step_finishes_it_and_exits_0(
        at: int, sig: int, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="streaming.pipeline")
    step = STEPS[at]
    steps = FakeSteps(signal_in=step, sig=sig)
    assert start_and_supervise(steps, poll_s=0) == 0
    # The step in progress finished; no later step ran.
    assert _ran(steps) == list(STEPS[:at + 1])
    assert f"{step}: went on" in steps.calls
    # What started is stopped: the queries, then the JVM (if it was started).
    started = [q.name for q in steps.queries]
    assert started == (["bronze"] if at == 4 else [])
    assert all(not q.isActive for q in steps.queries)
    assert [c for c in steps.calls if c.startswith("stop ")] == (
        [f"stop {n}" for n in started] + (["stop JVM"] if at >= 1 else []))
    assert not any(c.startswith("poll") for c in steps.calls)      # never supervised
    req = _records(caplog, "stop requested")
    assert req == [{"signal": sig, "during": step}]
    done = _records(caplog, "stop requested during start-up")
    assert len(done) == 1
    assert done[0]["after_step"] == step and done[0]["arrived_during"] == step
    assert done[0]["signal"] == sig and done[0]["queries_started"] == started
    assert [r["step"] for r in _records(caplog, "start-up step done")] == list(STEPS[:at + 1])


@pytest.mark.parametrize("sig", SIGNALS, ids=["SIGTERM", "SIGINT"])
def test_a_stop_while_silver_starts_is_seen_by_the_supervise_loop(sig: int) -> None:
    steps = FakeSteps(signal_in=STEPS[5], sig=sig)
    assert start_and_supervise(steps, poll_s=0) == 0
    assert _ran(steps) == list(STEPS)
    assert steps.calls[-3:] == ["stop bronze", "stop silver", "stop JVM"]
    assert not any(c.startswith("poll") for c in steps.calls)


@pytest.mark.parametrize("sig", SIGNALS, ids=["SIGTERM", "SIGINT"])
def test_the_normal_path_is_unchanged_a_stop_after_start_up_exits_0(
        sig: int, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="streaming.pipeline")
    steps = FakeSteps(sig=sig, stop_after_polls=3)
    assert start_and_supervise(steps, poll_s=0) == 0
    assert _ran(steps) == list(STEPS)
    assert steps.calls[len(STEPS):] == ["poll bronze"] * 3 + [
        "stop bronze", "stop silver", "stop JVM"]
    assert _records(caplog, "stop requested") == [{"signal": sig, "during": "running"}]
    assert _records(caplog, "stop requested during start-up") == []
    assert len(_records(caplog, "tables ready")) == 1


def test_the_normal_path_is_unchanged_a_failed_query_exits_1() -> None:
    steps = FakeSteps(fail_after_polls=2)
    assert start_and_supervise(steps, poll_s=0) == 1
    assert steps.calls[-3:] == ["poll bronze", "stop silver", "stop JVM"]


def test_a_held_lease_still_refuses_with_2_before_the_jvm() -> None:
    steps = FakeSteps(raise_in=STEPS[0], error=lease.LeaseHeldError("writer lease held by rp"))
    assert start_and_supervise(steps, poll_s=0) == pipeline.EXIT_REFUSED == 2
    assert steps.calls == [STEPS[0]]


@pytest.mark.parametrize("with_stop", [False, True], ids=["no-stop", "stop-in-the-step"])
def test_a_guard_refusal_exits_2_also_after_a_stop_request(with_stop: bool) -> None:
    steps = FakeSteps(raise_in=STEPS[3], error=BronzeStartupError("silver guard refused"),
                      signal_in=STEPS[3] if with_stop else None)
    assert start_and_supervise(steps, poll_s=0) == 2
    assert _ran(steps) == list(STEPS[:4])
    assert steps.calls[-1] == "stop JVM"


class Py4JNetworkError(Exception):
    """Named like py4j.protocol.Py4JNetworkError (no py4j on the laptop)."""


@pytest.mark.parametrize("error", [
    Py4JNetworkError("Answer from Java side is empty"),
    RuntimeError("[JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port"),
    ConnectionRefusedError(111, "Connection refused"),
], ids=["py4j-network", "gateway-exited", "connection-refused"])
def test_the_jvm_going_away_after_a_stop_request_exits_0_and_logs_both(
        error: Exception, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="streaming.pipeline")
    steps = FakeSteps(signal_in=STEPS[1], raise_in=STEPS[1], error=error)
    assert start_and_supervise(steps, poll_s=0) == 0
    assert _ran(steps) == [STEPS[0], STEPS[1]]
    assert _records(caplog, "stop requested") == [{"signal": signal.SIGTERM,
                                                    "during": STEPS[1]}]
    warn = [r for r in caplog.records if r.getMessage().startswith(
        "stop requested during start-up, and the JVM went away")]
    assert len(warn) == 1 and warn[0].levelno == logging.WARNING
    assert warn[0].fields["step"] == STEPS[1]                    # type: ignore[attr-defined]
    assert warn[0].fields["error_type"] == type(error).__name__  # type: ignore[attr-defined]
    assert _records(caplog, "failed to start") == []


def test_the_jvm_going_away_without_a_stop_request_still_exits_1(
        caplog: pytest.LogCaptureFixture) -> None:
    steps = FakeSteps(raise_in=STEPS[2], error=Py4JNetworkError("Error while receiving"))
    assert start_and_supervise(steps, poll_s=0) == 1
    assert [r["step"] for r in _records(caplog, "failed to start")] == [STEPS[2]]
    assert steps.calls[-1] == "stop JVM"


def test_another_error_after_a_stop_request_still_exits_1(
        caplog: pytest.LogCaptureFixture) -> None:
    steps = FakeSteps(signal_in=STEPS[2], raise_in=STEPS[2],
                      error=ValueError("bad option"))
    assert start_and_supervise(steps, poll_s=0) == 1
    assert [r["error"] for r in _records(caplog, "failed to start")] == ["bad option"]


def test_an_error_without_a_message_is_logged_not_raised(
        caplog: pytest.LogCaptureFixture) -> None:
    steps = FakeSteps(raise_in=STEPS[1], error=RuntimeError(""))
    assert start_and_supervise(steps, poll_s=0) == 1
    assert _records(caplog, "failed to start")[0]["error"] == ""


def test_jvm_gone_reads_the_whole_chain() -> None:
    try:
        try:
            raise Py4JNetworkError("Answer from Java side is empty")
        except Py4JNetworkError as inner:
            raise RuntimeError("prepare failed") from inner
    except RuntimeError as outer:
        assert jvm_gone(outer)
    assert not jvm_gone(ValueError("bad option"))
    assert not jvm_gone(BronzeStartupError("guard"))


def test_the_module_loads_without_pyspark() -> None:
    """The handlers can only come first if loading this module starts no Spark import
    (pyspark alone takes about a second; the job's process would get SIGTERM's default)."""
    code = ("import sys, streaming.pipeline; "
            "print(sorted(m for m in sys.modules if m.split('.')[0] in "
            "('pyspark', 'py4j', 'delta')))")
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True,
                         check=True, timeout=60)
    assert out.stdout.strip() == "[]"
