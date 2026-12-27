"""make smoke-avro (Phase 5): the pinned runs, the paths, and the harness with a fake Kafka, a fake
registry and a fake job, faults planted."""

from __future__ import annotations

import dataclasses
import io
import json
import urllib.error
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from common import avro_wire
from common.registry import Registered
from e2e import chaos_judge as judge
from e2e import smoke_avro as sa
from e2e.orchestrator import Abort
from simulator import corrupt
from simulator.config import SimulatorConfig, load_config
from simulator.generator import generate_events, max_timeline_span_ms
from streaming import known_schemas
from streaming.config import BronzeJobConfig, SilverJobConfig

START = datetime(2026, 12, 25, tzinfo=UTC)


def cfg(name: str) -> SimulatorConfig:
    seed, args = sa.RUNS[name]
    pairs = dict(zip(args[::2], args[1::2], strict=True))
    names = {"--format": "message_format", "--bad-fraction": "bad_fraction", "--pace": "pace",
             "--dup-fraction": "dup_fraction", "--event-schema": "event_schema",
             "--avro-damage-fraction": "avro_damage_fraction"}
    kinds = {"message_format": str, "pace": str, "event_schema": int}
    return dataclasses.replace(load_config(sa.CONFIG, env={}), seed=seed, **{
        names[k]: kinds.get(names[k], float)(v) for k, v in pairs.items()})


# --- the runs -------------------------------------------------------------------------------------

def test_the_timeline_is_shorter_than_the_watermark() -> None:
    c = cfg("after")
    assert max_timeline_span_ms(c) == 54_000 < c.assumed_watermark_s * 1000


def test_the_avro_run_has_all_four_damages_and_the_json_run_has_bad_data() -> None:
    c = cfg("after")
    events = generate_events(c, START)
    chosen = corrupt.choose_avro(events, c.seed, c.avro_damage_fraction)
    assert {x.kind for x in chosen.values()} == set(corrupt.AVRO_KINDS)
    assert [n for n in sa.RUNS if cfg(n).avro_damage_fraction > 0] == ["after"]
    c = cfg("json")
    assert set(c.bad_kinds) == set(corrupt.KINDS) - {"new_region"}
    chosen = corrupt.choose(generate_events(c, START), c.seed, c.bad_fraction, c.bad_kinds)
    assert len({x.kind for x in chosen.values()}) >= 8


def test_the_runs_of_version_2_carry_assists() -> None:
    assert [n for n in sa.RUNS if cfg(n).event_schema == 2] == ["new", "after"]
    assert [n for n in sa.RUNS if cfg(n).message_format == "json"] == ["json"]
    assert len({seed for seed, _ in sa.RUNS.values()}) == len(sa.RUNS)


# --- the paths -----------------------------------------------------------------------------------

def test_every_path_is_under_the_scratch_folder() -> None:
    ops = sa.Ops("game-events", "20261225T000000Z")
    inside = "/data/scratch/p5-avro/20261225T000000Z/"
    env = dict(x.split("=", 1) for x in ops.env()[1::2])
    b, s = BronzeJobConfig.from_env(env), SilverJobConfig.from_env(env)
    paths = [b.table_path, b.checkpoint_path, b.status_path, s.bronze_path, s.table_path,
             s.control_path, s.late_path, s.checkpoint_path, s.status_path, s.dlq_path,
             s.resolutions_path, s.replays_path, s.lease_path]
    assert all(p.startswith(inside) for p in paths), paths
    assert (s.dlq_path, s.resolutions_path, s.replays_path) == tuple(
        ops.paths()[k] for k in ("DLQ", "RESOLUTIONS", "REPLAYS"))
    assert set(sa.VERIFY_ARGS.values()) <= set(ops.paths())
    assert (env["TOPIC_NAME"], s.rules_version) == ("game-events-p5-avro-20261225t000000z", 3)
    assert ops.topic != ops.live_topic


def test_after_a_failure_only_this_runs_jobs_are_stopped(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[list[str]] = []

    def run(cmd: list[str], timeout: float) -> SimpleNamespace:
        asked.append(cmd)
        return SimpleNamespace(returncode=0, stdout="c1\nc2\n", stderr="")

    monkeypatch.setattr(sa, "run", run)
    sa.Ops("game-events", "20261225T000000Z").stop_jobs()
    assert asked == [["docker", "ps", "-q", "--filter", "name=^valkyrie-avro-20261225t000000z-"],
                     *(["docker", "stop", "-t", "60", c] for c in ("c1", "c2"))]


@pytest.mark.parametrize(("said", "ready"), [
    (b'{"master_available": true}', True), (b'{"master_available": false}', False),
    (b"no JSON", False), (b"{}", False), (None, False)])
def test_the_registry_is_ready_only_when_it_says_that_it_can_write(
        monkeypatch: pytest.MonkeyPatch, said: bytes | None, ready: bool) -> None:
    asked = []

    def urlopen(url: str, timeout: float) -> io.BytesIO:
        asked.append(url)
        if said is None:
            raise urllib.error.URLError("refused")
        return io.BytesIO(said)

    monkeypatch.setattr(sa.urllib.request, "urlopen", urlopen)
    ops = sa.Ops("game-events", "x")
    assert ops.registry_ready() is ready
    assert asked == [f"{ops.registry.url}/master_available"]


def test_version_3_changes_the_type_of_gold_only() -> None:
    v2, v3 = json.loads(avro_wire.schema_text(2)), json.loads(sa.version_3())
    changed = [f["name"] for f, g in zip(v2["fields"], v3["fields"], strict=True) if f != g]
    assert changed == ["gold"] and "another type" in str(
        known_schemas.unreadable_because(sa.version_3()))


# --- the harness, with fakes ----------------------------------------------------------------------

RANGE = SimpleNamespace(min=0, max=9)
GOOD = {"result": "PASS", "duplicate_kafka_offsets": 0, "messages_delivered": 10, "run_rows": 10,
        "silver": {"result": "PASS",
                   "oracle": {"verdicts": dict.fromkeys(("R4", "R5", "R6a", "R6b", "R6c", "R6d"),
                                                        "PASS")},
                   "dlq": {"verdicts": dict.fromkeys(
                       ("R8", "R9", "R10a", "R10b", "R10c", "R10d", "R11", "R12", "R14", "R15",
                        "R16"), "PASS")}}}


class FakeOps:
    """A job that reads at once. `plant` names what goes wrong."""

    def __init__(self, *plant: str) -> None:
        self.plant, self.t, self.did = set(plant), 0.0, []
        self.topic, self.stamp, self.root = "scratch", "S", Path("x")
        self.numbers: list[int] = []
        self.memories: dict[str, list[int]] = {}
        self.registry_on = self.kafka_on = True
        self.knows: list[int] = []
        self.jobs: list[dict[str, Any]] = []
        self.sending: dict[str, bool] = {}
        self.count, self.v2_seen, self.touched = 0, False, 0

    def now(self) -> float:
        return self.t

    def sleep(self, s: float) -> None:
        self.t += s
        if self.kafka_on and not ("needs_registry" in self.plant and not self.registry_on):
            self.count += 1
        if self.sending.get("new"):
            self.v2_seen = True

    def preflight(self) -> None:
        self.did.append("preflight")

    def live_state(self) -> dict[str, Any]:
        return {"end": len(self.did) if "live_changes" in self.plant else 0}

    def create_topic(self) -> None:
        self.did.append("topic")

    def registry_up(self, memory: str) -> None:
        self.registry_on, self.numbers = True, self.memories.setdefault(memory, [])

    def registry_kill(self) -> None:
        self.registry_on = "registry_survives" in self.plant
        self.did.append("registry killed")

    def registry_stop(self) -> None:
        self.registry_on = "registry_stays" in self.plant
        self.did.append("registry stopped")

    def registry_answers(self) -> bool:
        return self.registry_on

    def register(self, versions: Sequence[int]) -> list[Registered]:
        self.numbers += [v for v in versions if v not in self.numbers]
        order = self.numbers
        return [Registered(i + 1, i + 1, avro_wire.schema_text(v)) for i, v in enumerate(order)]

    def register_v3(self) -> str:
        return "ACCEPTED as number 3" if "takes_v3" in self.plant else "refused (409)"

    def kafka_stop(self) -> None:
        self.kafka_on = False
        self.did.append("kafka stopped")
        if "job_ends_with_kafka" in self.plant:
            self.jobs[-1].update(Running=False, ExitCode=1)
        if "job_oom" in self.plant:
            self.jobs[-1].update(Running=False, ExitCode=137, OOMKilled=True)

    def kafka_start(self) -> None:
        self.kafka_on = True

    def end_offsets(self) -> dict[int, int]:
        return {0: 0}

    def send(self, name: str) -> Any:
        self.sending[name] = name in ("faults", "old", "new") and "sent_at_once" not in self.plant
        self.v2_seen = self.v2_seen or name == "new"
        return SimpleNamespace(poll=lambda: None if self.sending[name] else 0)

    def sent(self, name: str, proc: Any) -> Any:
        self.sending[name] = False
        kinds = corrupt.AVRO_KINDS[:3 if "three_damages" in self.plant else 4]
        bad = SimpleNamespace(
            dlq_events=lambda: [SimpleNamespace(event_id=f"after-{i}", kind=k)
                                for i, k in enumerate(kinds)],
            expected_rejections={sa.BAD: 2, sa.UNKNOWN: 2})
        return SimpleNamespace(
            name=name, event_ids=[f"{name}-{i}" for i in range(10)], messages_delivered=10,
            kafka_offsets={list(sa.RUNS).index(name): RANGE},
            bad_data=bad if name == "after" else None)

    def start(self) -> str:
        swapped = bool(self.knows) and self.numbers[:len(self.knows)] != self.knows
        nothing = not self.knows and not self.registry_on
        refuses = (swapped and "never_refuses" not in self.plant) or (
            nothing and "knows_nothing_and_goes_on" not in self.plant)
        if not refuses:
            self.knows = list(self.numbers)
        elif ("writes_on_refusal" if swapped else "writes_without_registry") in self.plant:
            self.touched += 1
        self.jobs.append({"Running": not refuses, "ExitCode": 2 if refuses else 0,
                          "OOMKilled": False, "refused": refuses, "says": (
                              "holds no schema yet" if nothing else
                              "number 1 means another schema now")})
        return str(len(self.jobs) - 1)

    def state(self, name: str) -> dict[str, Any]:
        return self.jobs[int(name)]

    def logs(self, name: str) -> list[str]:
        if self.jobs[int(name)]["refused"]:
            return [json.dumps({"msg": "start-up refused", "error": (
                self.jobs[int(name)]["says"] + (
                    "" if "silent_message" in self.plant else ". WHAT TO DO NEXT"))})]
        return [json.dumps({"msg": "query started", "name": q}) for q in ("bronze", "silver")]

    def stop(self, name: str) -> None:
        self.jobs[int(name)].update(Running=False, ExitCode=0)

    def kill(self, name: str) -> None:
        self.jobs[int(name)].update(Running=False, ExitCode=137)
        self.did.append("job killed")

    def stop_jobs(self) -> None:
        self.did.append("jobs stopped")

    def remove(self, name: str) -> None:
        assert not self.jobs[int(name)]["Running"]

    def rows(self, table: str, columns: Sequence[str]) -> list[dict[str, Any]]:
        if table == "BRONZE_PATH":
            assert columns == ["decode_error", "schema_id"]
            return [{"decode_error": None, "schema_id": 1}, *(
                [{"decode_error": sa.UNKNOWN, "schema_id": 2}] if self.v2_seen else [])]
        assert table == "DLQ"
        rows = [{"reason_code": sa.UNKNOWN, "schema_id": 2, "kafka_partition": 4,
                 "kafka_offset": 3}] if self.v2_seen else []
        damaged = [sa.BAD, sa.BAD, sa.UNKNOWN, sa.UNKNOWN]
        if "after_waits_too" in self.plant:
            damaged.append(sa.UNKNOWN)
        if "damage_got_through" in self.plant:
            damaged.pop()
        if "after" in self.sending:
            rows += [{"reason_code": r, "schema_id": None, "kafka_partition": 5, "kafka_offset": i}
                     for i, r in enumerate(damaged)]
        return rows

    def committed(self) -> dict[int, int]:
        return {0: self.count}

    def silver_has_all(self) -> bool:
        return True

    def files(self) -> dict[str, tuple[int, int]]:
        return {"f": (1, self.touched)}

    def tables(self) -> judge.Tables:
        ids = [f"{n}-{i}" for n in sa.RUNS for i in range(10) if not (n == "after" and i < 4)]
        ids = ids[1:] if "one_lost" in self.plant else ids
        ids += ids[:1] if "one_twice" in self.plant else []
        return judge.Tables([(list(sa.RUNS).index(n), i) for n in sa.RUNS for i in range(10)],
                            ids, [], [], [("q", 0)])

    def replay(self, replay_id: str) -> dict[str, Any]:
        bad = "replay_fails" in self.plant
        return {"exit_code": 1 if bad else 0, "refused": None, "replay": {"counts": {"healed": 1}}}

    def verify(self, m: Any) -> tuple[int, dict[str, Any]]:
        rep = json.loads(json.dumps(GOOD))
        if "wrong_reading" in self.plant and m.name == "new":
            rep["silver"]["dlq"]["verdicts"]["R16"] = "FAIL"
        return 0, rep


def test_a_good_run_passes_and_does_the_faults_in_order() -> None:
    ops, ev = FakeOps(), {}
    sa.play(ops, ev)
    assert ops.did == ["preflight", "topic", "registry stopped", "registry killed",
                       "kafka stopped", "job killed"]
    assert ev["dead_letters"] == {**dict.fromkeys(sa.RUNS, {}), "new": {sa.UNKNOWN: 1},
                                  "after": {sa.BAD: 2, sa.UNKNOWN: 2}}
    assert ev["no_registry"]["exit_code"] == 2 and ev["no_registry"]["files_changed"] == []
    assert ev["swap"]["exit_code"] == 2 and [r["how"] for r in ev["job_ends"]] == [
        "kill", "stop", "stop"]
    assert not any(j["Running"] for j in ops.jobs)


def test_a_job_that_ends_with_kafka_is_started_again() -> None:
    ops, ev = FakeOps("job_ends_with_kafka"), {}
    sa.play(ops, ev)
    assert ev["faults"]["job_survived_kafka"] is False and len(ops.jobs) == 6


@pytest.mark.parametrize("plant,says", [
    ("three_damages", "lacks the damages"), ("needs_registry", "reads on without the registry"),
    ("registry_survives", "still answers"), ("job_oom", "the job ended with"),
    ("takes_v3", "ACCEPTED as number 3"), ("sent_at_once", "over before the kill"),
    ("after_waits_too", "not read straight"), ("damage_got_through", "not read straight"),
    ("replay_fails", "the replay ended with 1"),
    ("one_lost", "json: LOST: 1 of 10"), ("one_twice", "DUPLICATE"),
    ("wrong_reading", "new: R16 'FAIL'"), ("never_refuses", "NOT REFUSED"),
    ("writes_on_refusal", "the refused start wrote"), ("silent_message", "WHAT TO DO NEXT"),
    ("live_changes", "the live topic or lake changed"),
    ("registry_stays", "still answers"), ("knows_nothing_and_goes_on", "NOT REFUSED"),
    ("writes_without_registry", "the refused start wrote"),
])
def test_each_planted_fault_is_a_stop(plant: str, says: str) -> None:
    with pytest.raises(Abort) as e:
        sa.play(FakeOps(plant), {})
    assert e.value.code == sa.EXIT_STOP and says in str(e.value)


def test_main_writes_evidence_and_stops_the_registry(tmp_path: Path,
                                                     capsys: pytest.CaptureFixture[str]) -> None:
    ops = FakeOps("one_lost")
    code = sa.main(["--topic", "live", "--evidence-dir", str(tmp_path)], lambda *_: ops)
    found = json.loads(next(tmp_path.glob("smoke_avro_*.json")).read_text())
    assert (code, found["exit_code"], ops.did[-2:]) == (5, 5, ["jobs stopped", "registry stopped"])
    assert '"result":"FAIL"' in capsys.readouterr().out
