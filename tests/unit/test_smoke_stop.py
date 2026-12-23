"""Unit tests for e2e.smoke_stop's pure parts and docker-compose.scratch.yml (slice 4, D4.3)."""

from __future__ import annotations

import argparse
import json
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import yaml

from e2e import smoke_stop as ss
from e2e.catchup import ContainerState
from e2e.docker_ops import CommandError, Result
from e2e.maintenance_run import TABLES
from e2e.orchestrator import EXIT_SETUP, KAFKA_CONTAINER
from streaming.config import BronzeJobConfig, SilverJobConfig

ROOT = Path(__file__).resolve().parents[2]


def _line(msg: str, **fields: Any) -> str:
    return json.dumps({"ts": "2026-12-20T18:00:01.000+00:00", "level": "INFO",
                       "logger": "streaming.pipeline", "msg": msg, **fields})


def _snap(p: int = 5, c: int = 5, t: int = 5, versions: dict[str, int | None] | None = None,
          planned: int = 9, committed: int = 9) -> ss.Snapshot:
    return ss.Snapshot(silver={"query_id": "q", "P": p, "C": c, "T": t, "txn_known": True},
                       bronze={"query_id": "b", "planned": planned, "committed": committed},
                       versions=versions or {t_: 3 for t_ in TABLES})


STOPPED_IN_SILVER = [
    "Picked up JAVA_TOOL_OPTIONS: -Xss4m",
    _line("start-up step done", step="lease check", step_s=0.001, since_start_s=0.001),
    _line("start-up step done", step="JVM start", step_s=11.2, since_start_s=11.2),
    _line("start-up step done", step="bronze prepare", step_s=6.1, since_start_s=17.3),
    _line("stop requested", signal=15, during="silver prepare"),
    _line("start-up step done", step="silver prepare", step_s=9.0, since_start_s=26.3),
    _line("tables ready", bronze_mode="resume", silver_mode="resume"),
    _line("stop requested during start-up", signal=15, arrived_during="silver prepare",
          after_step="silver prepare", wait_s=4.2, queries_started=[]),
]


def _rec(lines: list[str], exit_code: int = 0, oom: bool = False,
         moved: list[str] | None = None) -> dict[str, Any]:
    return {"exit_code": exit_code, "oom_killed": oom, "timeline": ss.startup_timeline(lines),
            "changes": moved or []}


# --- the job's log -------------------------------------------------------------------

def test_startup_timeline_reads_steps_and_where_the_stop_landed() -> None:
    tl = ss.startup_timeline(STOPPED_IN_SILVER)
    assert [s["step"] for s in tl["steps"]] == ["lease check", "JVM start", "bronze prepare",
                                                "silver prepare"]
    assert tl["steps"][1]["step_s"] == 11.2
    assert tl["stop_requested"] == [{"signal": 15, "during": "silver prepare",
                                     "ts": "2026-12-20T18:00:01.000+00:00"}]
    assert tl["stopped_during_startup"][0]["after_step"] == "silver prepare"
    assert tl["tables_ready"] and tl["queries_started"] == [] and tl["refused"] == []
    assert tl["jvm_gone"] == []
    assert ss.landed(tl) == "silver prepare"


def test_startup_timeline_after_start_up_and_the_jvm_gone_line() -> None:
    lines = [_line("query started", name="bronze"), _line("query started", name="silver"),
             _line("stop requested", signal=15, during="running"),
             _line("stop requested during start-up, and the JVM went away during the step",
                   step="JVM start", error_type="Py4JNetworkError", error="x")]
    tl = ss.startup_timeline(lines)
    assert tl["queries_started"] == ["bronze", "silver"]
    assert ss.landed(tl) == "running"
    assert tl["stopped_during_startup"] == []      # an exact message, not a prefix
    assert tl["jvm_gone"] == [{"step": "JVM start", "error_type": "Py4JNetworkError",
                               "error": "x"}]
    assert ss.landed(ss.startup_timeline([])) == "not seen"


# --- judging one stop ----------------------------------------------------------------

def test_a_clean_stop_has_no_problems() -> None:
    assert ss.stop_problems(_rec(STOPPED_IN_SILVER)) == []


def test_each_failed_check_is_named() -> None:
    assert ss.stop_problems(_rec(STOPPED_IN_SILVER, exit_code=143)) == [
        "exit code 143 (expected 0)"]
    assert ss.stop_problems(_rec(STOPPED_IN_SILVER, exit_code=137, oom=True)) == [
        "exit code 137 (expected 0)", "the job was OOM killed"]
    unseen = [x for x in STOPPED_IN_SILVER if '"stop requested"' not in x]
    assert ss.stop_problems(_rec(unseen)) == [
        "the job never logged 'stop requested': its handler did not see the signal"]
    refused = [*STOPPED_IN_SILVER, _line("start-up refused", error="silver guard")]
    assert ss.stop_problems(_rec(refused))[0].startswith("a start-up refusal or failure: ")
    assert ss.stop_problems(_rec(STOPPED_IN_SILVER, moved=["silver: v3 -> v4 (a new commit)"])
                            ) == ["silver: v3 -> v4 (a new commit)"]
    # The job says it stopped after a step that is not its last "step done".
    odd = [x for x in STOPPED_IN_SILVER if '"step": "silver prepare", "step_s"' not in x]
    assert ss.stop_problems(_rec(odd)) == [
        "stopped after 'silver prepare', but the last step done is 'bronze prepare'"]


def test_changes_names_every_moved_part() -> None:
    before = _snap()
    assert ss.changes(before, _snap()) == []
    moved = ss.changes(before, _snap(p=6, versions={**before.versions, "control": 4},
                                     planned=10))
    assert moved[0].startswith("silver checkpoint/control changed:")
    assert moved[1].startswith("bronze checkpoint changed:")
    assert moved[2] == "control: v3 -> v4 (a new commit)"
    assert ss.changes(before, _snap(versions={**before.versions, "gold_runs": None})) == [
        "gold_runs: v3 -> vNone (a new commit)"]


def test_idle_problems() -> None:
    snap = _snap()
    end = {0: 10, 1: 7}
    assert ss.idle_problems(snap, end, {0: 10, 1: 7}, 3, None) == []
    got = ss.idle_problems(_snap(p=6, planned=10), end, {0: 9, 1: 7}, 2, None)
    assert got == ["silver checkpoint not quiescent: P 6, C 5, T 5",
                   "bronze checkpoint: planned 10, committed 9",
                   "bronze behind Kafka: p0: kafka end 10, committed 9",
                   "silver behind bronze: consumed 2, bronze at v3"]
    assert ss.idle_problems(snap, end, None, None, "no committed silver batch") == [
        "bronze checkpoint: no committed Kafka offsets",
        "silver behind bronze: consumed no committed silver batch, bronze at v3"]


def test_bronze_end_offsets_reads_the_committed_batch(tmp_path: Path) -> None:
    cp = tmp_path / "bronze"
    (cp / "offsets").mkdir(parents=True)
    (cp / "commits").mkdir()
    (cp / "offsets" / "7").write_text(
        'v1\n{"batchWatermarkMs":0}\n{"game-events":{"1":5,"0":12}}\n', encoding="utf-8")
    assert ss.bronze_end_offsets(cp, "game-events") is None       # nothing committed yet
    (cp / "commits" / "7").write_text("v1\n{}\n", encoding="utf-8")
    assert ss.bronze_end_offsets(cp, "game-events") == {0: 12, 1: 5}
    assert ss.bronze_end_offsets(cp, "other") is None


def test_snapshot_of_an_empty_folder_and_of_one_table(tmp_path: Path) -> None:
    snap = ss.snapshot(tmp_path)
    assert set(snap.versions) == set(TABLES) and set(snap.versions.values()) == {None}
    assert snap.silver["P"] is None and snap.bronze["committed"] is None
    log = tmp_path / "lake" / TABLES["bronze"] / "_delta_log"
    log.mkdir(parents=True)
    for v in (0, 1, 2):
        (log / f"{v:020d}.json").write_text("{}\n", encoding="utf-8")
    assert ss.snapshot(tmp_path).versions["bronze"] == 2


# --- small parsers -------------------------------------------------------------------

def test_docker_time() -> None:
    t = ss.docker_time("2026-12-20T18:00:01.123456789Z")
    assert t == pytest.approx(ss.log_time("2026-12-20T18:00:01.123+00:00") + 0.000456,
                              abs=1e-6)
    assert ss.docker_time("0001-01-01T00:00:00Z") is None
    assert ss.docker_time("2026-12-20T18:00:01Z") == ss.log_time("2026-12-20T18:00:01+00:00")


@pytest.fixture(params=["UTC", "Asia/Kolkata"])
def local_zone(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """This process's local time. On a machine set to UTC a lost zone would not show."""
    with monkeypatch.context() as m:
        m.setenv("TZ", request.param)
        time.tzset()
        yield request.param
    time.tzset()


@pytest.mark.parametrize("zone", ["Z", "+00:00"])
@pytest.mark.parametrize("digits", range(10))
def test_docker_time_reads_both_zones_with_0_to_9_digits(local_zone: str, zone: str,
                                                         digits: int) -> None:
    fraction = "123456789"[:digits]
    text = "2026-12-20T18:00:01" + (f".{fraction}" if digits else "") + zone
    micros = int(fraction[:6].ljust(6, "0"))
    assert ss.docker_time(text) == datetime(2026, 12, 20, 18, 0, 1, micros, UTC).timestamp()


def test_docker_time_reads_another_zone_right(local_zone: str) -> None:
    assert ss.docker_time("2026-12-20T23:30:01.123456789+05:30") == (
        ss.docker_time("2026-12-20T18:00:01.123456789Z"))


@pytest.mark.parametrize("text", [
    "2026-12-20T18:00:01", "2026-12-20T18:00:01.123456789", "0001-01-01T00:00:00", "2026-12-20"])
def test_docker_time_refuses_a_time_without_a_zone(local_zone: str, text: str) -> None:
    with pytest.raises(ValueError, match="not a docker time with a zone"):
        ss.docker_time(text)


@pytest.mark.parametrize("text", [
    "", "now", "Z", "0001-", "2026-12-20T18:00:01.Z", "2026-12-20T18:00:01.1234567890Z",
    "2026-12-20T18:00:01.1234567x9Z",                      # fromisoformat() alone reads this one
    "2026-12-20T18:00:01.123456789Z ", "2026-12-20T18:00:01.123456789 +0000 UTC",
    "2026-13-20T18:00:01Z", "2026-12-20T25:00:01Z"])
def test_docker_time_refuses_a_text_it_cannot_read(text: str) -> None:
    with pytest.raises(ValueError):
        ss.docker_time(text)


def test_docker_time_has_none_for_no_value_and_for_the_zero_time() -> None:
    assert ss.docker_time(None) is None
    assert ss.docker_time("0001-01-01T00:00:00Z") is None
    assert ss.docker_time("0001-01-01T00:00:00+00:00") is None


def test_parse_moments() -> None:
    assert ss.parse_moments("2,5, 10") == (2.0, 5.0, 10.0)
    for bad in ("", "0", "2,-1"):
        with pytest.raises(argparse.ArgumentTypeError):
            ss.parse_moments(bad)


def test_the_plan_moments() -> None:
    assert ss.LIVE_MOMENTS == (2, 5, 10, 15, 20, 30, 40, 50)
    assert ss.FRESH_MOMENTS == (5, 20, 40)


def test_env_problem() -> None:
    scratch = [f"{k}={ss.SCRATCH_IN_CONTAINER}x" for k in ss.PATH_ENV]
    live = ["BRONZE_PATH=/data/lake/bronze/game_events", "LOG_LEVEL=INFO"]
    assert ss.env_problem(scratch, fresh=True) is None
    assert ss.env_problem(live, fresh=False) is None
    assert ss.env_problem(live, fresh=True) == f"not on the scratch lake: {list(ss.PATH_ENV)}"
    assert ss.env_problem(scratch[:1], fresh=False) == (
        "scratch paths in the default job: ['BRONZE_PATH']")


# --- who may stop the job: main() with the real first checks and a fake docker (D10.3) ----

STOPPED_WHEN_WE_BEGAN = "it was stopped when we began"
LEFT_AS_IT_WAS = "nothing was started or stopped: the job is as it was"


class FakeDocker:
    """The two containers. `up` starts the job; `inspect` then fails, so the run ends early."""

    def __init__(self, job_runs: bool, kafka_runs: bool = True) -> None:
        self.job_runs, self.kafka_runs = job_runs, kafka_runs
        self.calls: list[str] = []

    def container_state(self, name: str) -> ContainerState:
        runs = self.kafka_runs if name == KAFKA_CONTAINER else self.job_runs
        return ContainerState(exists=True, status="running" if runs else "exited")

    def up(self, fresh: bool) -> Result:
        self.calls.append("up")
        self.job_runs = True
        return Result(0, "", "")

    def stop(self, fresh: bool) -> Result:
        self.calls.append("stop")
        self.job_runs = False
        return Result(0, "", "")

    def inspect(self, fmt: str) -> Any:
        raise CommandError("docker inspect failed (planted)")


def _main(docker: FakeDocker, argv: list[str], tmp_path: Path,
          monkeypatch: pytest.MonkeyPatch) -> tuple[int, dict[str, Any]]:
    """main() in an empty folder; its exit code and its evidence file."""
    monkeypatch.chdir(tmp_path)                            # no .env, no lake
    monkeypatch.delenv("COMPOSE_FILE", raising=False)
    for name in ("container_state", "up", "stop", "inspect"):
        monkeypatch.setattr(ss, name, getattr(docker, name))
    monkeypatch.setattr(ss, "kafka_offsets", lambda topic, time_arg: {0: 5})
    code = ss.main([*argv, "--evidence-dir", str(tmp_path / "ev")])
    [evidence] = (tmp_path / "ev").glob("smoke_stop_*.json")
    return code, json.loads(evidence.read_text(encoding="utf-8"))


@pytest.mark.parametrize("argv", [[], ["--fresh"]])
@pytest.mark.parametrize(("kafka_runs", "why"), [
    (True, "the job is running; stop it first"), (False, "Kafka is not running")])
def test_a_refusal_leaves_a_running_job_alone(
        argv: list[str], kafka_runs: bool, why: str, tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    docker = FakeDocker(job_runs=True, kafka_runs=kafka_runs)
    code, ev = _main(docker, argv, tmp_path, monkeypatch)
    out = capsys.readouterr().out
    assert code == ev["exit_code"] == EXIT_SETUP and why in ev["error"]
    assert docker.job_runs and docker.calls == []
    assert LEFT_AS_IT_WAS in out and STOPPED_WHEN_WE_BEGAN not in out


def test_after_the_first_checks_passed_a_job_left_running_is_stopped(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str]) -> None:
    docker = FakeDocker(job_runs=False)
    code, ev = _main(docker, ["--fresh"], tmp_path, monkeypatch)
    out = capsys.readouterr().out
    assert code == ev["exit_code"] == EXIT_SETUP and "planted" in ev["error"]
    assert ev["pre"]["kafka_messages_retained"] == 0       # the real first checks ran and passed
    assert docker.calls == ["up", "stop"] and not docker.job_runs
    assert STOPPED_WHEN_WE_BEGAN in out and LEFT_AS_IT_WAS not in out


# --- docker-compose.scratch.yml ------------------------------------------------------

def _compose(name: str) -> dict[str, Any]:
    return yaml.safe_load((ROOT / name).read_text(encoding="utf-8"))


def test_the_scratch_file_moves_every_data_path_of_the_job_and_nothing_else() -> None:
    default = _compose("docker-compose.yml")["services"]["spark"]["environment"]
    scratch = _compose(ss.SCRATCH_FILE)
    assert list(scratch) == ["services"] and list(scratch["services"]) == ["spark"]
    assert list(scratch["services"]["spark"]) == ["environment"]
    env = scratch["services"]["spark"]["environment"]
    data_paths = sorted(k for k, v in default.items() if str(v).startswith("/data/"))
    assert sorted(env) == data_paths == sorted(ss.PATH_ENV)
    for k, v in env.items():
        assert v.startswith(ss.SCRATCH_IN_CONTAINER), k
        assert v == default[k].replace("/data/", ss.SCRATCH_IN_CONTAINER, 1), k


def test_the_jobs_derived_paths_follow_the_scratch_file() -> None:
    env = _compose(ss.SCRATCH_FILE)["services"]["spark"]["environment"]
    b, s = BronzeJobConfig.from_env(env), SilverJobConfig.from_env(env)
    paths = [b.table_path, b.checkpoint_path, b.status_path, s.bronze_path, s.table_path,
             s.control_path, s.late_path, s.checkpoint_path, s.status_path, s.dlq_path,
             s.resolutions_path, s.replays_path, s.lease_path]
    assert all(p.startswith(ss.SCRATCH_IN_CONTAINER) for p in paths), paths


def test_no_other_compose_file_mentions_the_scratch_lake() -> None:
    """`make faults-config-check` checks the merged default config; this checks every compose
    file but the scratch one. (It globs rather than naming the faults file in quotes, which
    test_compose_faults_isolated would read as loading it.)"""
    others = sorted(p.name for p in ROOT.glob("docker-compose*.y*ml") if p.name != ss.SCRATCH_FILE)
    assert "docker-compose.yml" in others and len(others) >= 2, others
    for name in others:
        text = (ROOT / name).read_text(encoding="utf-8")
        assert "/data/scratch" not in text, name
