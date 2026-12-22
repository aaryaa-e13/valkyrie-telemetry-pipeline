"""make smoke-recreate (slice 8b, D4.9): the delete guard, the pinned runs, and the harness with a
fake Kafka and a fake job, faults planted."""

from __future__ import annotations

import dataclasses
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from common.manifest_reader import Manifest, OffsetRange
from e2e import smoke_recreate as sr
from e2e.orchestrator import Abort
from simulator.config import load_config
from simulator.generator import generate_events
from streaming.config import BronzeJobConfig, SilverJobConfig
from streaming.topic_guard import SCRATCH_ROOT, recreated_message

ROOT = Path(__file__).resolve().parents[2]
IDS = ["AAAAAAAAAAAAAAAAAAAAAQ", "AAAAAAAAAAAAAAAAAAAAAg", "AAAAAAAAAAAAAAAAAAAAAw"]


# --- only the scratch topic can be deleted ----------------------------------------------------

@pytest.mark.parametrize("name", ["game-events", "", "game-events-p4-recreate ", "game-events-p4",
                                  "GAME-EVENTS-P4-RECREATE", "__consumer_offsets", None])
def test_delete_refuses_every_name_but_the_scratch_one(name: Any) -> None:
    def no_admin() -> Any:
        raise AssertionError("Kafka was contacted")

    with pytest.raises(ValueError, match="refusing to delete topic"):
        sr.delete_topic(name, no_admin)


def test_delete_deletes_the_scratch_topic() -> None:
    deleted: list[str] = []

    class Admin:
        def delete_topics(self, names: list[str], operation_timeout: float) -> dict[str, Any]:
            deleted.extend(names)
            return {names[0]: self}

        def result(self, timeout: float) -> None:
            pass

    sr.delete_topic(sr.SCRATCH_TOPIC, Admin)
    assert deleted == ["game-events-p4-recreate"]


def test_no_other_code_deletes_a_topic() -> None:
    users = sorted(str(f.relative_to(ROOT)) for d in ("common", "simulator", "streaming", "e2e",
                                                      "bench", "docker")
                   for f in (ROOT / d).rglob("*") if f.suffix in (".py", ".sh")
                   and any(w in f.read_text(encoding="utf-8")
                           for w in ("delete_topics", "deleteTopics", "--delete")))
    assert users == ["e2e/smoke_recreate.py"]
    assert "--delete" not in (ROOT / "Makefile").read_text(encoding="utf-8")


# --- the job's scratch paths ------------------------------------------------------------------

def test_every_path_of_the_job_is_under_the_scratch_folder() -> None:
    inside = f"/data/{sr.SCRATCH.as_posix()}/x/base"
    assert inside.startswith(SCRATCH_ROOT)
    env = {k: f"{inside}/{rel}" for k, rel in sr.JOB_ENV.items()}
    b, s = BronzeJobConfig.from_env(env), SilverJobConfig.from_env(env)
    paths = [b.table_path, b.checkpoint_path, b.status_path, s.bronze_path, s.table_path,
             s.control_path, s.late_path, s.checkpoint_path, s.status_path, s.dlq_path,
             s.resolutions_path, s.replays_path, s.lease_path]
    assert all(p.startswith(inside + "/") for p in paths), paths


# --- the three runs all go to partition 0 -----------------------------------------------------

def murmur2(data: bytes) -> int:
    """Kafka's own partitioner hash (org.apache.kafka.common.utils.Utils.murmur2)."""
    m, mask, n = 0x5BD1E995, 0xFFFFFFFF, len(data)
    h = (0x9747B28C ^ n) & mask
    for i in range(0, n - n % 4, 4):
        k = (int.from_bytes(data[i:i + 4], "little") * m) & mask
        h = ((h * m) & mask) ^ (((k ^ (k >> 24)) * m) & mask)
    if n % 4:
        h = ((h ^ int.from_bytes(data[n - n % 4:], "little")) * m) & mask
    h = ((h ^ (h >> 13)) * m) & mask
    return h ^ (h >> 15)


def partition(match_id: str) -> int:
    return (murmur2(match_id.encode()) & 0x7FFFFFFF) % sr.PARTITIONS


def test_the_reference_partitioner_agrees_with_real_manifests() -> None:
    seen = [(match, p) for f in (ROOT / "tests/fixtures/manifests").glob("*.json")
            for match, x in json.loads(f.read_text())["matches"].items()
            for p in x.get("partitions", [])]
    assert len(seen) >= 10 and all(partition(match) == p for match, p in seen)


@pytest.mark.parametrize(("name", "messages"), [("R1", 13), ("R2", 5), ("R3", 15)])
def test_the_pinned_runs_go_to_partition_0(name: str, messages: int) -> None:
    seed, matches = sr.RUNS[name]
    cfg = dataclasses.replace(load_config(str(ROOT / sr.CONFIG)), seed=seed, num_matches=matches)
    for start in (datetime(2026, 12, 22, tzinfo=UTC), datetime(2027, 3, 1, 7, tzinfo=UTC)):
        events = generate_events(cfg, start)
        assert len(events) == messages and {partition(e.match_id) for e in events} == {0}


# --- the harness, with a fake Kafka and a fake job --------------------------------------------

COUNTS = {"R1": 13, "R2": 5, "R3": 15}


class FakeOps:
    """`plant`: never_refuses, writes_on_refusal, refuses_always, same_id, twice, other_file_id,
    live_changes, hangs, shorter_reads_on, silent_message."""

    def __init__(self, **plant: Any) -> None:
        self.plant, self.t = plant, 0.0
        self.created, self.exists = 0, False
        self.topic: list[str] = []
        self.lakes: dict[str, dict[str, Any]] = {}
        self.jobs: dict[str, dict[str, Any]] = {}
        self.removed: list[str] = []
        self.live_reads = 0

    def now(self) -> float:
        return self.t

    def sleep(self, s: float) -> None:
        self.t += s

    def preflight(self) -> None:
        pass

    def live_state(self) -> dict[str, Any]:
        self.live_reads += 1
        return {"topic_id": "live", "n": self.live_reads if self.plant.get("live_changes") else 0}

    def topic_id(self, name: str) -> str | None:
        assert name == sr.SCRATCH_TOPIC
        n = 1 if self.plant.get("same_id") else self.created
        return IDS[n - 1] if self.exists else None

    def create_topic(self) -> None:
        assert not self.exists
        self.created, self.exists, self.topic = self.created + 1, True, []

    def delete_topic(self) -> None:
        assert self.exists
        self.exists = False

    def send(self, name: str) -> Manifest:
        first, n = len(self.topic), COUNTS[name]
        self.topic += [f"{name}-{i}" for i in range(n)]
        return Manifest(Path(f"{name}.json"), 6, name, 1, sr.SCRATCH_TOPIC, n,
                        tuple(("m", f"{name}-{i}") for i in range(n)),
                        {0: OffsetRange(first, first + n - 1, n)}, messages_delivered=n,
                        topic_id=self.topic_id(sr.SCRATCH_TOPIC))

    def start(self, lake: str, check_off: bool) -> str:
        data = self.lakes.setdefault(lake, {"id": None, "rows": [], "end": 0, "junk": 0})
        now = self.topic_id(sr.SCRATCH_TOPIC)
        job: dict[str, Any] = {"lake": lake, "at": self.t, "log": [], "exit": None,
                               "dies": float("inf"), "reads_on": True}
        name = f"job-{len(self.jobs) + 1}"
        self.jobs[name] = job
        if self.plant.get("hangs") == name:
            job["reads_on"] = False
            return name
        if data["id"] is None:
            data["id"] = now
            self.log(job, 20, "topic ID stored with a new checkpoint")
        elif self.plant.get("refuses_always") or (
                data["id"] != now and not check_off and not self.plant.get("never_refuses")):
            error = ("no" if self.plant.get("silent_message") else recreated_message(
                sr.SCRATCH_TOPIC, data["id"], str(now), Path("f")))
            self.log(job, 20, "start-up refused", error=error)
            job.update(dies=self.t + 21, code=2, reads_on=False)
            data["junk"] += bool(self.plant.get("writes_on_refusal"))
            return name
        elif data["id"] == now:
            self.log(job, 20, "topic ID checked: the same topic")
        else:
            self.log(job, 20, "TEST ONLY: the topic was recreated, and the check is off")
        for q in ("bronze", "silver"):
            self.log(job, 40, "query started", name=q)
        if len(self.topic) < data["end"] and not self.plant.get("shorter_reads_on"):
            self.log(job, 43, "x", error="Partition 0's offset was changed from 13 to 5")
            job.update(dies=self.t + 44, code=1, reads_on=False)
        return name

    def log(self, job: dict[str, Any], after: float, msg: str, **kw: Any) -> None:
        job["log"].append((job["at"] + after, json.dumps({"ts": "x", "msg": msg, **kw})))

    def state(self, name: str) -> dict[str, Any]:
        job = self.jobs[name]
        data = self.lakes[job["lake"]]
        if job["exit"] is None and self.t >= job["dies"]:
            job["exit"] = job["code"]
        if job["exit"] is None and job["reads_on"] and self.t > job["at"] + 45:
            new = list(enumerate(self.topic))[data["end"]:]
            data["rows"] += [(0, o, e) for o, e in new] * (2 if self.plant.get("twice") else 1)
            data["end"] = max(data["end"], len(self.topic))
        return {"Running": job["exit"] is None, "ExitCode": job["exit"], "OOMKilled": False}

    def logs(self, name: str) -> list[str]:
        return [x for at, x in self.jobs[name]["log"] if at <= self.t]

    def stop(self, name: str) -> None:
        if self.jobs[name]["exit"] is None:
            self.jobs[name]["exit"] = 0

    def remove(self, name: str) -> None:
        assert self.jobs[name]["exit"] is not None
        self.removed.append(name)

    def copy(self, lake: str, to: str) -> None:
        assert to not in self.lakes
        self.lakes[to] = {**self.lakes[lake], "rows": list(self.lakes[lake]["rows"])}

    def files(self, lake: str) -> dict[str, str]:
        return {k: str(v) for k, v in self.lakes[lake].items()}

    def stored_id(self, lake: str) -> str | None:
        return "other" if self.plant.get("other_file_id") else self.lakes[lake]["id"]

    def status_id(self, lake: str) -> str | None:
        return self.lakes[lake]["id"]

    def committed(self, lake: str) -> dict[int, int]:
        return {0: self.lakes[lake]["end"]}

    def bronze_rows(self, lake: str) -> list[tuple[int, int, str | None]]:
        return list(self.lakes[lake]["rows"])

    def verify(self, lake: str, m: Manifest) -> dict[str, Any]:
        missing = len(m.event_ids - {e for _, _, e in self.lakes[lake]["rows"]})
        return {"result": "FAIL" if missing else "PASS", "missing_ids": missing}


def play(**plant: Any) -> tuple[FakeOps, dict[str, Any], Abort | None]:
    ops, ev = FakeOps(**plant), {}
    try:
        sr.play(ops, ev)
    except Abort as exc:
        return ops, ev, exc
    finally:
        json.dumps(sr.summary_of(ev), default=str)
    return ops, ev, None


def test_a_good_run_passes_and_shows_the_silent_loss() -> None:
    ops, ev, problem = play()
    assert problem is None
    assert (ev["old_id"], ev["new_id"]) == (IDS[0], IDS[1])
    assert ev["refused"]["exit_code"] == 2 and ev["refused"]["files_changed"] == []
    assert ev["shorter"]["as_expected"] and ev["shorter"]["exit_code"] == 1
    assert ev["grown"]["as_expected"] and ev["grown"]["exit_code"] == 0
    # R2 is lost whole; of R3, what lies below the old checkpoint's offset 13
    assert ev["grown"]["missing"] == {"R2": 5, "R3": 8}
    assert len(ops.jobs) == 5 and ops.removed == list(ops.jobs)
    assert [ev[k]["check_off"] for k in ("first", "same", "refused", "shorter", "grown")] == [
        False, False, False, True, True]


def test_a_leftover_scratch_topic_is_replaced_first() -> None:
    ops = FakeOps()
    ops.create_topic()
    ops.topic = ["old"] * 50
    ev: dict[str, Any] = {}
    sr.play(ops, ev)
    assert ops.created == 3 and ev["first"]["verify"]["result"] == "PASS"


@pytest.mark.parametrize(("plant", "text"), [
    ({"never_refuses": True}, "NOT REFUSED: exit 0"),        # the harness stopped it
    ({"writes_on_refusal": True}, "the refused start wrote: ['junk']"),
    ({"silent_message": True}, "the refusal does not say 'WHAT TO DO NEXT'"),
    ({"refuses_always": True}, "second start, same topic: refused"),
    ({"same_id": True}, "nothing was tested"),
    ({"twice": True}, "Kafka offsets twice"),
    ({"other_file_id": True}, "the topic IDs differ"),
    ({"live_changes": True}, "the live topic or lake changed"),
    ({"hangs": "job-2"}, "not where it should be")])
def test_every_planted_fault_is_a_stop(plant: dict[str, Any], text: str) -> None:
    ops, _, problem = play(**plant)
    assert problem is not None and problem.code == sr.EXIT_STOP and text in str(problem)
    assert all(j["exit"] is not None for j in ops.jobs.values())      # nothing left running


def test_another_behaviour_of_spark_without_the_refusal_is_only_reported() -> None:
    _, ev, problem = play(shorter_reads_on=True)
    assert problem is None and ev["shorter"]["as_expected"] is False
    assert sr.summary_of(ev)["shorter"]["as_expected"] is False


def test_expected_loss_counts_the_messages_below_the_old_offsets() -> None:
    m = FakeOps()
    m.create_topic()
    m.send("R2")
    r3 = m.send("R3")
    assert sr.expected_loss({0: 13}, r3) == 8 and sr.expected_loss({}, r3) == 0
    assert sr.expected_loss({0: 100}, r3) == 15 and sr.expected_loss({0: 5}, r3) == 0
