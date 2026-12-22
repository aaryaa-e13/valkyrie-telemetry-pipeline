"""The topic's Kafka ID, everywhere it is read, stored or compared (slice 8b, D4.9).

No Kafka and no JVM: one try to read the ID is a fake, and so is the clock.
"""

from __future__ import annotations

import ast
import json
import signal
import sys
import types
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from common.manifest_reader import ManifestError, load_manifest, parse_manifest
from common.topic_id import canonical_topic_id
from e2e import catchup, orchestrator
from simulator import producer as producer_mod
from simulator.manifest import MANIFEST_VERSION, build_manifest
from streaming import topic_guard as tg
from streaming.config import BronzeJobConfig, SilverJobConfig
from streaming.pipeline import STEPS, SparkSteps, start_and_supervise
from streaming.start_guard import BronzeStartupError
from streaming.status import update_status
from tests.unit.test_pipeline_stop import FakeSteps, _keep_handlers, _ran, _records  # noqa: F401

ROOT = Path(__file__).resolve().parents[2]
LIVE = "F_rleh6QQ-G9C3_3-lxn9w"           # as Kafka and the JVM print it
CONFLUENT = "F/rleh6QQ+G9C3/3+lxn9w"      # the same ID from confluent-kafka
OTHER = "AAAAAAAAAAAAAAAAAAAAAQ"


# --- one spelling -----------------------------------------------------------------------------

def test_both_spellings_are_the_same_id() -> None:
    assert canonical_topic_id(CONFLUENT) == canonical_topic_id(LIVE) == LIVE
    assert canonical_topic_id(CONFLUENT + "==") == LIVE


@pytest.mark.parametrize("bad", [None, "", 7, "A" * 22, "A" * 21, "A" * 23, LIVE[:-1] + "!",
                                 LIVE + "\n", "game-events"])
def test_what_is_no_topic_id_is_refused(bad: object) -> None:
    with pytest.raises(ValueError, match="topic ID"):       # "A" * 22 is Kafka's "no ID"
        canonical_topic_id(bad)


# --- the wait for Kafka -----------------------------------------------------------------------

class Kafka:
    """Answers with LIVE after `down_s`; a failing try uses its whole timeout."""

    def __init__(self, down_s: float, stop_at: float = float("inf"), topic_id: str = LIVE) -> None:
        self.t, self.down_s, self.stop_at, self.topic_id = 100.0, down_s, 100.0 + stop_at, topic_id
        self.tries: list[tuple[float, float]] = []           # (began, timeout)
        self.up_at = 100.0 + down_s

    def read(self, timeout_s: float) -> str:
        self.tries.append((self.t - 100.0, timeout_s))
        if self.t >= self.up_at:
            self.t += 0.1
            return self.topic_id
        self.t += timeout_s
        raise tg.TopicReadError("No resolvable bootstrap urls")

    def sleep(self, s: float) -> None:
        self.t += s

    def stop(self) -> bool:
        return self.t >= self.stop_at

    def wait(self) -> dict[str, Any]:
        return {"clock": lambda: self.t, "sleep": self.sleep}

    def run(self) -> str:
        return tg.wait_for_topic_id(self.read, self.stop, **self.wait())


def test_kafka_away_for_less_than_30_s() -> None:
    k = Kafka(down_s=17.0)
    assert k.run() == LIVE and len(k.tries) == 4 and k.t - 100.0 < 20.0


def test_kafka_away_for_more_than_30_s_is_an_error_not_a_refusal() -> None:
    k = Kafka(down_s=300.0)
    with pytest.raises(tg.TopicIdUnavailable, match="within 30 s .*nothing was written"):
        k.run()
    assert k.t - 100.0 <= 30.5 and not issubclass(tg.TopicIdUnavailable, BronzeStartupError)
    assert all(began < 30.0 and began + timeout <= 30.5 for began, timeout in k.tries)


@pytest.mark.parametrize("stop_at", [0.5, 5.5, 12.0])
def test_a_stop_request_ends_the_wait_after_the_try_in_progress(stop_at: float) -> None:
    k = Kafka(down_s=300.0, stop_at=stop_at)
    with pytest.raises(tg.StopDuringWait):
        k.run()
    assert k.t - 100.0 <= stop_at + tg.TRY_S + tg.PAUSE_S
    assert all(began <= stop_at for began, _ in k.tries)      # no try starts after the stop


def test_a_stop_request_does_not_discard_an_answer() -> None:
    assert Kafka(down_s=0.0, stop_at=0.0).run() == LIVE


# --- compare, store, refuse -------------------------------------------------------------------

def check(tmp_path: Path, kafka: Kafka, resuming: bool = True, **kw: Any) -> str:
    return tg.check_topic_id(tmp_path / "cp", "game-events", kafka.read, kafka.stop,
                             resuming=resuming, **{**kafka.wait(), **kw})


def stored_file(tmp_path: Path) -> Path:
    return tmp_path / "cp" / tg.FILE_NAME


@pytest.mark.parametrize(("resuming", "text"), [
    (True, "THIS START WAS NOT CHECKED"), (False, "stored with a new checkpoint")])
def test_the_first_start_stores_the_id_and_says_whether_it_was_checked(
        tmp_path: Path, caplog: pytest.LogCaptureFixture, resuming: bool, text: str) -> None:
    caplog.set_level("INFO")
    assert check(tmp_path, Kafka(0.0), resuming) == LIVE
    data = json.loads(stored_file(tmp_path).read_text())
    assert (data["topic"], data["topic_id"]) == ("game-events", LIVE)
    assert [p.name for p in stored_file(tmp_path).parent.iterdir()] == [tg.FILE_NAME]
    assert any(text in r.getMessage() for r in caplog.records)


def test_the_same_topic_starts_and_the_file_stays(tmp_path: Path) -> None:
    check(tmp_path, Kafka(0.0))
    before = stored_file(tmp_path).stat()
    assert check(tmp_path, Kafka(7.0)) == LIVE
    assert stored_file(tmp_path).stat().st_mtime_ns == before.st_mtime_ns


def test_a_recreated_topic_is_refused_and_told_what_to_do(tmp_path: Path) -> None:
    check(tmp_path, Kafka(0.0))
    before = stored_file(tmp_path).read_bytes()
    with pytest.raises(BronzeStartupError) as exc:
        check(tmp_path, Kafka(0.0, topic_id=OTHER))
    text = str(exc.value)
    for part in (LIVE, OTHER, "WHAT TO DO NEXT", "NEW name", "BRONZE_ALLOW_REBUILD=1",
                 "Nothing was written", "not been tested", "D4.9"):
        assert part in text
    assert stored_file(tmp_path).read_bytes() == before


@pytest.mark.parametrize("content", ["", "{not json", "[]", "{}", '{"topic_id": null}',
                                     '{"topic_id": "short"}', "\udcff"])
def test_a_file_that_does_not_read_is_refused_and_never_overwritten(tmp_path: Path,
                                                                    content: str) -> None:
    f = stored_file(tmp_path)
    f.parent.mkdir()
    f.write_bytes(content.encode("utf-8", "surrogateescape"))
    before, k = f.read_bytes(), Kafka(0.0)
    with pytest.raises(BronzeStartupError, match="does not read.*WHAT TO DO NEXT"):
        check(tmp_path, k)
    assert f.read_bytes() == before and k.tries == []         # refused before Kafka was asked


@pytest.mark.parametrize("error", ["silent", "stop"])
def test_nothing_is_stored_if_kafka_does_not_answer(tmp_path: Path, error: str) -> None:
    k = Kafka(300.0, stop_at=3.0 if error == "stop" else float("inf"))
    with pytest.raises(tg.StopDuringWait if error == "stop" else tg.TopicIdUnavailable):
        check(tmp_path, k)
    assert not stored_file(tmp_path).exists()


# --- the test-only switch ---------------------------------------------------------------------

def test_the_switch_lets_a_recreated_topic_through_on_a_scratch_lake_only(tmp_path: Path) -> None:
    check(tmp_path, Kafka(0.0))
    new = Kafka(0.0, topic_id=OTHER)
    with pytest.raises(BronzeStartupError, match="scratch lake only"):
        check(tmp_path, new, check_off=True)
    # The stored ID is returned: the status file then still names the old topic.
    assert check(tmp_path, new, check_off=True, scratch_root=f"{tmp_path}/") == LIVE
    assert json.loads(stored_file(tmp_path).read_text())["topic_id"] == LIVE


def test_the_switch_cannot_be_used_on_the_live_checkpoint() -> None:
    for path in ("/data/checkpoints/bronze", "/data/scratch/../checkpoints/bronze"):
        with pytest.raises(BronzeStartupError, match="scratch lake only"):
            tg.check_topic_id(path, "game-events", Kafka(0.0).read, lambda: False, resuming=True,
                              check_off=True)


def test_the_switch_is_off_by_default_and_in_no_compose_file() -> None:
    assert BronzeJobConfig.from_env({}).topic_id_check_off is False
    assert BronzeJobConfig.from_env({tg.CHECK_OFF_VAR: "1"}).topic_id_check_off is True
    # `make faults-config-check` greps this prefix in the merged default config.
    assert tg.CHECK_OFF_VAR.startswith("VALKYRIE_FAULT")
    files = [*ROOT.glob("docker-compose*.y*ml"), ROOT / ".env.example"]
    assert len(files) >= 4 and not [f for f in files if tg.CHECK_OFF_VAR in f.read_text()]


# --- the job ----------------------------------------------------------------------------------

def test_a_stop_during_the_wait_for_kafka_exits_0(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level("INFO", logger="streaming.pipeline")
    steps = FakeSteps(signal_in=STEPS[2], raise_in=STEPS[2], error=tg.StopDuringWait("3 s"))
    assert start_and_supervise(steps, poll_s=0) == 0
    assert _ran(steps) == list(STEPS[:3]) and steps.calls[-1] == "stop JVM"
    done = _records(caplog, "stop requested during start-up")
    assert [(d["after_step"], d["arrived_during"]) for d in done] == [(STEPS[1], STEPS[2])]
    # what `make smoke-stop` compares: the last step that logged "start-up step done"
    assert _records(caplog, "start-up step done")[-1]["step"] == STEPS[1]
    assert _records(caplog, "failed to start") == _records(caplog, "start-up refused") == []


def test_kafka_silent_for_too_long_exits_1(caplog: pytest.LogCaptureFixture) -> None:
    steps = FakeSteps(raise_in=STEPS[2], error=tg.TopicIdUnavailable("not within 30 s"))
    assert start_and_supervise(steps, poll_s=0) == 1
    assert _records(caplog, "failed to start")[0]["step"] == STEPS[2]


def test_the_steps_see_the_stop_request() -> None:
    seen: list[bool] = []

    class Steps(FakeSteps):
        def prepare_bronze(self) -> str:
            seen.append(self.should_stop())
            signal.raise_signal(signal.SIGTERM)
            seen.append(self.should_stop())
            return "resume"

    assert start_and_supervise(Steps(), poll_s=0) == 0 and seen == [False, True]


def test_the_job_passes_the_check_to_bronze(monkeypatch: pytest.MonkeyPatch) -> None:
    got: dict[str, Any] = {}
    fake = types.ModuleType("streaming.bronze")
    fake.kafka_source = lambda spark, cfg: "df"                             # type: ignore
    fake.topic_check = lambda *a: got.update(check=a) or "the check"        # type: ignore
    fake.prepare_bronze = lambda *a: got.update(prepare=a) or "resume"      # type: ignore
    monkeypatch.setitem(sys.modules, "streaming.bronze", fake)
    bcfg = BronzeJobConfig.from_env({})
    steps = SparkSteps(bcfg, SilverJobConfig.from_env({}), "local[1]", "1g")
    steps._spark, steps._listener = "spark", "listener"                     # type: ignore
    steps.should_stop = stop = lambda: True
    assert steps.prepare_bronze() == "resume"
    assert got["prepare"] == ("spark", bcfg, "df", "the check")
    assert got["check"] == ("spark", bcfg, "listener", stop)


@pytest.mark.parametrize(("refusal", "stop", "code", "text"), [
    (None, False, 1, "not within 30 s"),              # only Kafka is the problem
    ("W=61 but recorded 60", False, 2, "W=61 but recorded 60"),
    (None, True, 0, "while silver's guards ran"),     # D4.3: a stop during start-up exits 0
    ("W=61 but recorded 60", True, 2, "W=61 but recorded 60"),
])
def test_a_refusal_of_silver_is_not_hidden_by_a_silent_kafka(
        refusal: str | None, stop: bool, code: int, text: str,
        monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    """The gate of 2026-12-22 found this: silver's guard was never reached without Kafka."""
    caplog.set_level("INFO", logger="streaming.pipeline")
    calls: list[Any] = []

    def silent(*a: Any) -> str:
        raise tg.TopicIdUnavailable("not within 30 s")

    def guards(spark: Any, cfg: Any) -> str:
        calls.append((spark, cfg))
        if stop:
            signal.raise_signal(signal.SIGTERM)
        if refusal:
            raise BronzeStartupError(refusal)          # SilverStartupError is a subclass
        return "resume"

    bronze, silver = types.ModuleType("streaming.bronze"), types.ModuleType("streaming.silver")
    bronze.kafka_source = lambda spark, cfg: "df"                           # type: ignore
    bronze.topic_check = lambda *a: "the check"                             # type: ignore
    bronze.prepare_bronze = silent                                          # type: ignore
    silver.silver_guards = guards                                           # type: ignore
    monkeypatch.setitem(sys.modules, "streaming.bronze", bronze)
    monkeypatch.setitem(sys.modules, "streaming.silver", silver)
    scfg = SilverJobConfig.from_env({})

    class Steps(SparkSteps):
        def check_lease(self) -> None: ...

        def start_jvm(self) -> None:
            self._spark = types.SimpleNamespace(stop=lambda: calls.append("JVM stopped"))
            self._listener = "listener"                                     # type: ignore

    steps = Steps(BronzeJobConfig.from_env({}), scfg, "local[1]", "1g")
    assert start_and_supervise(steps, poll_s=0) == code
    assert calls == [(steps._spark, scfg), "JVM stopped"]
    msg, field = {0: ("the wait for Kafka was cut short", "why"),
                  1: ("failed to start", "error"), 2: ("start-up refused", "error")}[code]
    assert [r[field] for r in _records(caplog, msg)] == [text]


def test_no_code_of_the_job_prepares_bronze_without_the_check() -> None:
    calls = [(f.name, len(n.args)) for f in sorted((ROOT / "streaming").glob("*.py"))
             for n in ast.walk(ast.parse(f.read_text(encoding="utf-8")))
             if isinstance(n, ast.Call) and getattr(n.func, "id", None) == "prepare_bronze"]
    assert calls == [("bronze.py", 4), ("pipeline.py", 4)]


# --- the status file and the catch-up guard ---------------------------------------------------

RECORD = {"batch_id": 3, "run_id": "r", "end_offset": {"game-events": {"0": 9}}}


def test_the_status_file_carries_the_id_only_if_known() -> None:
    kw = {"query_name": "bronze", "query_id": "Q"}
    assert "topic_id" not in update_status(None, RECORD, **kw)
    first = update_status(None, RECORD, **kw, topic_id=LIVE)
    assert first["topic_id"] == LIVE and first["status_version"] == 2
    snap = catchup.snapshot_from_status(first)
    assert snap is not None and snap.topic_id == LIVE
    old = catchup.snapshot_from_status(update_status(None, RECORD, **kw))
    assert old is not None and old.topic_id is None


@pytest.mark.parametrize(("version", "manifest_id", "status_id", "verdict", "text"), [
    (5, None, LIVE, "not checked", "not checked: a v5 manifest"),
    (1, None, None, "not checked", "not checked: a v1 manifest"),
    (6, LIVE, LIVE, "equal", LIVE),
    (6, LIVE, OTHER, "refused", "deleted and created again"),
    (6, LIVE, None, "refused", "status file has none"),
    (6, None, LIVE, "refused", "manifest has no topic ID"),
    (7, None, None, "refused", "manifest has no topic ID")])
def test_the_guard_compares_the_two_ids(version: int, manifest_id: str | None,
                                        status_id: str | None, verdict: str, text: str) -> None:
    out = catchup.check_topic_id(version, manifest_id, status_id)
    assert out.verdict == verdict and text in out.text


class Waiter:
    """wait_for_catch_up with a planted status file."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, status_id: str | None,
                 batch: int) -> None:
        from tests.unit.test_catchup import NOW

        snap = catchup.StatusSnapshot("Q", batch, NOW, {"game-events": {0: 99}}, status_id)
        self.said: list[str] = []
        monkeypatch.setattr(orchestrator, "snapshot", lambda path: (snap, NOW))
        monkeypatch.setattr(orchestrator, "say", self.said.append)
        monkeypatch.setattr(orchestrator, "container_state",
                            lambda name: catchup.ContainerState(exists=True, status="running"))
        monkeypatch.setattr(orchestrator, "timeout_report", lambda *a: "not caught up")
        self.baseline = replace(snap, batch_id=4)

    def wait(self, manifest: Any) -> dict[str, Any]:
        args = types.SimpleNamespace(status_path=Path("x"), poll=0.0)
        return orchestrator.wait_for_catch_up(manifest, self.baseline, args, 0.0, False)


def v6(tmp_path: Path, version: int = 6) -> Any:
    raw = json.loads((ROOT / "tests/fixtures/bad_run.json").read_text())["manifest"]
    if version < 6:
        raw["manifest_version"] = version
        del raw["topic_id"]
    f = tmp_path / "run_x.json"
    f.write_text(json.dumps(raw))
    return replace(load_manifest(f), kafka_offsets={0: catchup.OffsetRange(0, 9, 10)})


def test_catch_up_prints_the_verdict_and_refuses_a_v6_run_without_a_match(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    m = v6(tmp_path)
    w = Waiter(monkeypatch, m.topic_id, batch=5)
    assert w.wait(m)["topic_id"]["check"] == "equal" and any("are equal" in s for s in w.said)
    for wrong in (None, OTHER):
        with pytest.raises(orchestrator.Abort, match="topic ID") as exc:
            Waiter(monkeypatch, wrong, batch=5).wait(m)
        assert exc.value.code == orchestrator.EXIT_SETUP


def test_catch_up_says_that_an_old_manifest_was_not_checked(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    w = Waiter(monkeypatch, LIVE, batch=5)
    assert w.wait(v6(tmp_path, 5))["topic_id"]["check"] == "not checked"
    assert any("topic ID not checked: a v5 manifest" in s for s in w.said)


def test_a_status_file_from_before_the_run_is_no_reason_to_refuse(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The first run after the upgrade: the old status file has no ID until the next batch."""
    with pytest.raises(orchestrator.Abort) as exc:
        Waiter(monkeypatch, None, batch=4).wait(v6(tmp_path))
    assert exc.value.code == orchestrator.EXIT_TIMEOUT


# --- manifest v6 and the simulator ------------------------------------------------------------

def _v6_raw() -> dict[str, Any]:
    return json.loads((ROOT / "tests/fixtures/bad_run.json").read_text())["manifest"]


def test_a_v6_manifest_carries_the_id_and_older_ones_do_not() -> None:
    raw = _v6_raw()
    assert MANIFEST_VERSION == raw["manifest_version"] == 6
    assert parse_manifest(raw).topic_id == raw["topic_id"] == LIVE
    assert parse_manifest({**raw, "manifest_version": 5}).topic_id is None


@pytest.mark.parametrize("bad", ["absent", None, "", "A" * 22, "nonsense"])
def test_a_v6_manifest_without_a_usable_id_is_refused(bad: str | None) -> None:
    raw = _v6_raw()
    if bad == "absent":
        del raw["topic_id"]
    else:
        raw["topic_id"] = bad
    with pytest.raises(ManifestError, match="must have the topic's Kafka ID"):
        parse_manifest(raw)


def test_the_writer_refuses_a_run_without_an_id() -> None:
    from datetime import UTC, datetime

    kw: dict[str, Any] = {"run_id": "x", "config": {}, "start_time": datetime.now(UTC),
                          "events": [], "delivered_ids": [], "failed_ids": [],
                          "partitions_by_match": {}}
    with pytest.raises(ValueError, match="topic ID"):
        build_manifest(**kw, topic_id="")
    assert build_manifest(**kw, topic_id=CONFLUENT)["topic_id"] == LIVE


class _Answer:
    def __init__(self, value: Any) -> None:
        self.value = value

    def result(self, timeout: float) -> Any:
        if isinstance(self.value, Exception):
            raise self.value
        return types.SimpleNamespace(topic_id=self.value)


@pytest.mark.parametrize(("answer", "want"), [
    (CONFLUENT, LIVE), ("A" * 22, None), (TimeoutError("late"), None),
    (producer_mod.KafkaException("down"), None)])
def test_the_simulator_reads_the_id_before_it_sends(monkeypatch: pytest.MonkeyPatch, answer: Any,
                                                    want: str | None) -> None:
    class Admin:
        def __init__(self, conf: dict[str, Any]) -> None:
            assert "acks" not in conf                       # a producer setting: a warning

        def describe_topics(self, topics: Any, request_timeout: float) -> dict[str, _Answer]:
            return {"t": _Answer(answer)}

    monkeypatch.setattr(producer_mod, "AdminClient", Admin)
    p = producer_mod.EventProducer("localhost:1", "t", "test")
    if want:
        assert p.topic_id() == want
    else:
        with pytest.raises(RuntimeError, match="cannot read the ID of topic 't'"):
            p.topic_id()
