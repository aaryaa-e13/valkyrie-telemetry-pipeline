"""make smoke-avro: JSON and Avro in one topic, a new schema version, and a registry that fails
(Phase 5 slices 5.2, 5.4 and 5.5; DECISIONS D5.4-D5.6).

Everything happens on a topic of its own (game-events-p5-avro-<time>), a lake of its own
(data/scratch/p5-avro/<time>/) and a registry that keeps its schemas in a topic of its own. The
live topic and lake are not touched, but Kafka itself is stopped once for 15 s, so the live job must
be stopped.

    1. FAULT, the wrong order on purpose: the very first start, and the registry is off. The job
       knows no schema, so it must refuse (exit 2) and write nothing. Then the registry comes, it
       knows version 1 only, and the job starts under rules version 3
    2. a JSON run with bad data beside an Avro run
    3. FAULTS during an Avro run: the registry is killed, then Kafka is stopped. The job reads on
    4. version 2 is registered, version 3 (gold as a text) is refused and leaves nothing behind
    5. FAULT, the wrong order on purpose: version 2 is sent, beside version 1, before the job knows
       it. Its messages become dead letters (unknown_schema_id). The job is killed (SIGKILL) amid
       this and starts again: now it knows version 2. A new run goes straight through, but for the
       four damages of an Avro message that it holds
    6. a replay heals what waited; verify judges every run; the ids are counted without Spark too
    7. FAULT: the registry has lost its memory and gives the numbers anew, the other way round. The
       job must refuse to start (exit 2) and write nothing. With the old registry it starts again

A STOP (exit 5) is any problem that `play` finds. Exit 2: it could not begin. Topic, lake and the
registry's topics are kept.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import subprocess
import sys
import time
import urllib.request
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from common import avro_wire, delta_log
from common.manifest_reader import Manifest, load_manifest
from common.registry import (
    DEFAULT_URL,
    Registered,
    Registry,
    RegistryRefused,
    RegistryUnavailable,
    register_ours,
)
from e2e import catchup, replay_run
from e2e import chaos_judge as judge
from e2e import faults_check as fc
from e2e import smoke_recreate as sr
from e2e import smoke_stop as ss
from e2e.docker_ops import COMPOSE, CommandError, container_state, run, run_verify, service_running
from e2e.orchestrator import EXIT_SETUP, KAFKA_CONTAINER, Abort, rule_verdicts, say
from streaming.status import read_status

EXIT_STOP = sr.EXIT_STOP
TOPIC_PREFIX, SCRATCH = "game-events-p5-avro-", Path("scratch/p5-avro")
MANIFESTS, CONFIG = Path("manifests/p5-avro"), "simulator/config.avro.yaml"
REGISTRY = "valkyrie-schema-registry"
RULES_VERSION = 3
UNKNOWN, BAD = "unknown_schema_id", "bad_avro"
KAFKA_DOWN_S, READ_TIMEOUT_S = 15.0, 180.0
AVRO, REALTIME = ("--format", "avro"), ("--pace", "realtime")
# name -> (seed, arguments)
RUNS: dict[str, tuple[int, tuple[str, ...]]] = {
    "json": (5301, ("--format", "json", "--bad-fraction", "0.2", "--dup-fraction", "0.1")),
    "avro": (5302, (*AVRO, "--dup-fraction", "0.1")),
    "faults": (5303, (*AVRO, *REALTIME)),
    "old": (5304, (*AVRO, *REALTIME)),
    "new": (5305, (*AVRO, *REALTIME, "--event-schema", "2")),
    # The damages need both numbers: one is a good event under the other version's number.
    "after": (5306, (*AVRO, "--event-schema", "2", "--avro-damage-fraction", "0.15")),
}
LAKE = {**sr.JOB_ENV, "DLQ": "lake/silver/dead_letter",
        "RESOLUTIONS": "lake/_control/dlq_resolutions", "REPLAYS": "lake/_control/replays"}
VERIFY_ARGS = {"--table-path": "BRONZE_PATH", "--silver-path": "SILVER_PATH",
               "--control-path": "SILVER_CONTROL_PATH", "--late-path": "SILVER_LATE_PATH",
               "--silver-checkpoint": "SILVER_CHECKPOINT_PATH",
               "--bronze-checkpoint": "BRONZE_CHECKPOINT_PATH", "--dlq-path": "DLQ",
               "--resolutions-path": "RESOLUTIONS", "--replays-path": "REPLAYS"}


def version_3() -> str:
    """A change that the registry must refuse: gold was a number and becomes a text."""
    s = json.loads(avro_wire.schema_text(2))
    fields = [{**f, "type": ["null", "string"]} if f["name"] == "gold" else f for f in s["fields"]]
    return json.dumps({**s, "fields": fields})


class Ops:
    """Everything the harness does to Docker, Kafka, the registry and the scratch folder."""

    now, sleep = staticmethod(time.time), staticmethod(time.sleep)

    def __init__(self, live_topic: str, stamp: str) -> None:
        self.live_topic, self.stamp, self.n = live_topic, stamp, 0
        self.topic = TOPIC_PREFIX + stamp.lower()
        self.root = Path("data") / SCRATCH / stamp
        self.registry = Registry(os.environ.get("SCHEMA_REGISTRY_URL") or DEFAULT_URL)

    # --- the beginning ---

    def preflight(self) -> None:
        if os.environ.get("COMPOSE_FILE"):
            raise Abort(EXIT_SETUP, "COMPOSE_FILE is set: refusing")
        if not container_state(KAFKA_CONTAINER).running:
            raise Abort(EXIT_SETUP, "Kafka is not running; run `make up`")
        for service in ("spark", "spark-batch", "spark-tools"):
            if service_running(service):
                raise Abort(EXIT_SETUP, f"a container of {service} is running: this test stops "
                                        "Kafka for a while")

    def live_state(self) -> dict[str, Any]:
        """What must be the same afterwards: the live topic and this folder's lake."""
        return {"end_offsets": ss.kafka_offsets(self.live_topic, "-1"),
                "lake": asdict(ss.snapshot(Path("data")))}

    def create_topic(self) -> None:
        from confluent_kafka.admin import AdminClient, NewTopic

        admin = AdminClient({"bootstrap.servers": sr.BOOTSTRAP})
        admin.create_topics([NewTopic(self.topic, sr.PARTITIONS, 1)])[self.topic].result(timeout=60)

    # --- the registry ---

    def registry_up(self, memory: str) -> None:
        """A registry with this memory (its topic in Kafka); a new topic is an empty registry."""
        env = {**os.environ, "REGISTRY_TOPIC": f"_schemas-p5-avro-{self.stamp.lower()}-{memory}"}
        res = subprocess.run([*COMPOSE, "--profile", "registry", "up", "-d", "--no-deps", "--wait",
                              "schema-registry"], env=env, timeout=180, text=True,
                             capture_output=True, check=False)
        if res.returncode != 0:
            raise Abort(EXIT_SETUP, f"the registry does not start: {res.stderr.strip()[-300:]}")
        if not self.registry_ready():
            raise Abort(EXIT_SETUP, "Docker calls the registry healthy, but it cannot write")

    def registry_ready(self) -> bool:
        """It has read all its schemas and may write (Karapace: it is the master). The health check
        in docker-compose.yml asks the same."""
        try:
            with urllib.request.urlopen(f"{self.registry.url}/master_available", timeout=5) as a:
                return json.load(a) == {"master_available": True}
        except (OSError, ValueError):
            return False

    def registry_kill(self) -> None:
        self._must(["docker", "kill", "--signal", "KILL", REGISTRY], 60)

    def registry_stop(self) -> None:
        run(["docker", "stop", "-t", "20", REGISTRY], timeout=60)

    def registry_answers(self) -> bool:
        try:
            self.registry.all(avro_wire.subject(self.topic))
        except RegistryUnavailable:
            return False
        return True

    def register(self, versions: Sequence[int]) -> list[Registered]:
        found: list[Registered] = []
        for v in versions:                       # in this order: it decides the numbers
            found = register_ours(self.registry, self.topic, [v])
        return found

    def register_v3(self) -> str:
        try:
            number = self.registry.register(avro_wire.subject(self.topic), version_3())
        except RegistryRefused as exc:
            return f"refused ({exc.status})"
        return f"ACCEPTED as number {number}"

    # --- Kafka ---

    @staticmethod
    def _must(cmd: list[str], timeout: float) -> None:
        res = run(cmd, timeout=timeout)
        if res.returncode != 0:
            raise Abort(EXIT_STOP, f"{' '.join(cmd)}: {res.stderr.strip()[-300:]}")

    def kafka_stop(self) -> None:
        self._must(["docker", "stop", "-t", "60", KAFKA_CONTAINER], 90)

    def kafka_start(self) -> None:
        self._must(["docker", "start", KAFKA_CONTAINER], 60)
        wait(self, self.kafka_answers, 120, "Kafka answers again")

    def kafka_answers(self) -> bool:
        try:
            return bool(self.end_offsets())
        except (CommandError, ValueError):
            return False

    def end_offsets(self) -> dict[int, int]:
        return ss.kafka_offsets(self.topic, "-1")

    # --- the simulator (from this folder's .venv: two at once, no image to build) ---

    def send(self, name: str) -> subprocess.Popen[str]:
        seed, extra = RUNS[name]
        folder = MANIFESTS / self.stamp
        folder.mkdir(parents=True, exist_ok=True)
        log = (folder / f"{name}.log").open("w", encoding="utf-8")
        return subprocess.Popen(
            [sys.executable, "-m", "simulator.main", "--config", CONFIG, "--seed", str(seed),
             "--topic", self.topic, "--bootstrap-servers", sr.BOOTSTRAP, "--manifest-dir",
             folder.as_posix(), *extra], stdout=log, stderr=subprocess.STDOUT, text=True)

    def sent(self, name: str, proc: subprocess.Popen[str]) -> Manifest:
        try:
            code = proc.wait(timeout=240)
        except subprocess.TimeoutExpired as exc:
            proc.kill()
            raise Abort(EXIT_STOP, f"run {name} does not end") from exc
        folder = MANIFESTS / self.stamp
        found = list(folder.glob(f"run_*_seed{RUNS[name][0]}.json"))
        if code != 0 or len(found) != 1:
            tail = (folder / f"{name}.log").read_text(encoding="utf-8")[-400:]
            raise Abort(EXIT_STOP, f"run {name}: exit {code}, manifests {found}: {tail}")
        return load_manifest(found[0])

    # --- the job ---

    def paths(self) -> dict[str, str]:
        inside = f"/data/{SCRATCH.as_posix()}/{self.stamp}"
        return {k: f"{inside}/{rel}" for k, rel in LAKE.items()}

    def env(self) -> list[str]:
        env = {"TOPIC_NAME": self.topic, "QUALITY_RULES_VERSION": str(RULES_VERSION),
               "BRONZE_ALLOW_REBUILD": "0", "SILVER_ALLOW_REBUILD": "0",
               **{k: v for k, v in self.paths().items() if k in sr.JOB_ENV}}
        return [x for k, v in env.items() for x in ("-e", f"{k}={v}")]

    def job_name(self, n: object) -> str:
        return f"valkyrie-avro-{self.stamp.lower()}-{n}"

    def start(self) -> str:
        self.n += 1
        name = self.job_name(self.n)
        self.root.mkdir(parents=True, exist_ok=True)
        self._must([*COMPOSE, "--profile", "spark", "run", "-d", "-T", "--no-deps", "--name", name,
                    *self.env(), "spark"], 120)
        return name

    def state(self, name: str) -> dict[str, Any]:
        res = run(["docker", "inspect", "-f", "{{json .State}}", name], timeout=20)
        if res.returncode != 0:
            raise CommandError(f"docker inspect {name}: {res.stderr.strip()}")
        return json.loads(res.stdout)

    def logs(self, name: str) -> list[str]:
        res = run(["docker", "logs", name], timeout=30)
        return (res.stdout + res.stderr).splitlines()

    def stop(self, name: str) -> None:
        run(["docker", "stop", "-t", "60", name], timeout=90)

    def stop_jobs(self) -> None:
        """After a failure a job of this run may still work. Its container stays, for its log."""
        res = run(["docker", "ps", "-q", "--filter", f"name=^{self.job_name('')}"], timeout=30)
        for container in res.stdout.split():
            self.stop(container)

    def kill(self, name: str) -> None:
        self._must(["docker", "kill", "--signal", "KILL", name], 60)

    def remove(self, name: str) -> None:
        """Remove this harness's own ended container (its log is in the evidence)."""
        run(["docker", "rm", name], timeout=30)

    # --- the lake ---

    def rows(self, table: str, columns: Sequence[str]) -> list[dict[str, Any]]:
        path = self.root / LAKE[table]
        return [] if delta_log.current_version(path) is None else fc.live_rows(path, columns)

    def committed(self) -> dict[int, int]:
        return ss.bronze_end_offsets(self.root / LAKE["BRONZE_CHECKPOINT_PATH"], self.topic) or {}

    def silver_has_all(self) -> bool:
        """Has silver read every version of bronze's table?"""
        bronze = self.root / LAKE["BRONZE_PATH"]
        version = delta_log.current_version(bronze)
        status = read_status(self.root / LAKE["SILVER_STATUS_PATH"])
        return version is not None and catchup.check_silver_caught_up(
            catchup.delta_snapshot_from_status(status), None, version).caught_up

    def files(self) -> dict[str, tuple[int, int]]:
        return {str(f.relative_to(self.root)): (f.stat().st_size, f.stat().st_mtime_ns)
                for f in sorted(self.root.rglob("*")) if f.is_file()}

    def tables(self) -> judge.Tables:
        resolved = {r["dlq_key"] for r in self.rows("RESOLUTIONS", ["dlq_key"])}
        return judge.Tables(
            bronze=[(r["kafka_partition"], r["kafka_offset"])
                    for r in self.rows("BRONZE_PATH", ["kafka_partition", "kafka_offset"])],
            silver=[r["event_id"] for r in self.rows("SILVER_PATH", ["event_id"])],
            late=[r["event_id"] for r in self.rows("SILVER_LATE_PATH", ["event_id"])],
            open_dlq=[r["event_id"] for r in self.rows("DLQ", ["dlq_key", "key_kind", "event_id"])
                      if r["key_kind"] == "event_id" and r["dlq_key"] not in resolved],
            control=[(r["silver_query_id"], r["batch_id"])
                     for r in self.rows("SILVER_CONTROL_PATH", ["silver_query_id", "batch_id"])])

    # --- the replay and verify ---

    def replay(self, replay_id: str) -> dict[str, Any]:
        def job(rid: str, version: int, reasons: Sequence[str]) -> tuple[int, str]:
            res = run([*COMPOSE, "--profile", "batch", "run", "--rm", "-T", *self.env(),
                       "spark-batch", "python", "-m", "streaming.replay", "--replay-id", rid,
                       "--rules-version", str(version), "--reasons", ",".join(reasons)],
                      timeout=600)
            return res.returncode, res.stdout + res.stderr

        def not_here() -> None:
            raise replay_run.Refused("the job was not at rest")

        paths = replay_run.Paths(self.root / LAKE["SILVER_CHECKPOINT_PATH"],
                                 self.root / LAKE["SILVER_CONTROL_PATH"])
        return asdict(replay_run.run(replay_id, RULES_VERSION, [UNKNOWN], replay_run.Ops(
            job_running=lambda: service_running("spark"), start_job=not_here, stop_job=not_here,
            read_state=lambda: replay_run.read_state(paths), run_replay=job,
            batch_running=lambda: service_running("spark-batch")), paths))

    def verify(self, m: Manifest) -> tuple[int, dict[str, Any]]:
        paths = self.paths()
        res = run_verify(m.path.as_posix(), [x for flag, k in VERIFY_ARGS.items()
                                             for x in (flag, paths[k])], fail_on_duplicates=True)
        try:
            return res.returncode, json.loads(res.stdout)
        except ValueError as exc:
            raise CommandError(f"verify gave no report (exit {res.returncode}): "
                               f"{(res.stdout + res.stderr)[-400:]}") from exc


# --- waiting -------------------------------------------------------------------------------------

def wait(ops: Any, until: Callable[[], bool], seconds: float, what: str) -> float:
    began = ops.now()
    while not until():
        if ops.now() - began > seconds:
            raise Abort(EXIT_STOP, f"not within {seconds:.0f} s: {what}")
        ops.sleep(1.0)
    return round(ops.now() - began, 1)


def running(ops: Any, name: str) -> None:
    """The job runs; if not, that is the finding, not the timeout that would follow."""
    st = ops.state(name)
    if not st.get("Running"):
        raise Abort(EXIT_STOP, f"the job ended on its own: exit {st.get('ExitCode')}, OOM "
                               f"{st.get('OOMKilled')}: {ops.logs(name)[-3:]}")


def begin(ops: Any) -> str:
    """Start the job and wait until both queries run."""
    name = ops.start()

    def up() -> bool:
        running(ops, name)
        return sr.both_started(ops.logs(name))
    wait(ops, up, sr.START_TIMEOUT_S, "both queries run")
    return name


def read_all(ops: Any, name: str) -> float:
    """Until bronze and silver have everything that is in the topic now."""
    end = ops.end_offsets()

    def done() -> bool:
        running(ops, name)
        got = ops.committed()
        return all(got.get(p, 0) >= o for p, o in end.items()) and ops.silver_has_all()
    return wait(ops, done, READ_TIMEOUT_S, f"the job has read up to {end}")


def end(ops: Any, name: str, ev: dict[str, Any], how: str = "stop") -> dict[str, Any]:
    """Stop or kill the job; what it was like goes into the evidence, its container away."""
    getattr(ops, how)(name)
    st, lines = ops.state(name), ops.logs(name)
    rec = {"how": how, "exit_code": st.get("ExitCode"), "oom_killed": bool(st.get("OOMKilled")),
           "knew": [r.get("known") for r in ss.records(lines, "schemas checked")], "log": lines}
    ev.setdefault("job_ends", []).append(rec)
    ops.remove(name)
    must([f"the job was killed for its memory ({how})"] if rec["oom_killed"] else [])
    want = 137 if how == "kill" else 0
    must([f"exit {rec['exit_code']} after {how}, expected {want}"]
         if rec["exit_code"] != want else [])
    return rec


def must(problems: Sequence[str]) -> None:
    if problems:
        raise Abort(EXIT_STOP, "\n  ".join(problems), short="; ".join(problems))


# --- judging (pure) -------------------------------------------------------------------------------

def good_ids(m: Manifest) -> frozenset[str]:
    """The ids that belong in silver or late: not those whose only message was damaged."""
    assert m.event_ids is not None
    bad = m.bad_data.dlq_events() if m.bad_data else []
    return frozenset(m.event_ids) - {b.event_id for b in bad}


def dead_letters(m: Manifest, rows: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    """The run's dead letters by reason, by where its messages lie in Kafka."""
    at = m.kafka_offsets or {}
    return dict(sorted(Counter(
        r["reason_code"] for r in rows if r["kafka_partition"] in at
        and at[r["kafka_partition"]].min <= r["kafka_offset"] <= at[r["kafka_partition"]].max
    ).items()))


def avro_damage_problems(m: Manifest) -> list[str]:
    """The run must hold all four damages, or it proves little (the seed is fixed)."""
    kinds = {b.kind for b in m.bad_data.dlq_events()} if m.bad_data else set()
    want = {"avro_cut_off", "avro_wrong_number", "avro_unknown_number", "avro_rubbish"}
    return [f"run after lacks the damages {sorted(want - kinds)}"] if want - kinds else []


def straight_problems(m: Manifest, found: Mapping[str, int]) -> list[str]:
    """Dead letters of this run are its damaged messages and nothing else."""
    want = dict(m.bad_data.expected_rejections) if m.bad_data else {}
    return [f"run after was not read straight: {dict(found)}, expected {want}"
            ] if dict(found) != want else []


def number_problems(found: Sequence[Registered], order: Sequence[int]) -> list[str]:
    """Does the registry's lowest number mean order[0], the next one order[1]?"""
    got = [r.fingerprint for r in sorted(found, key=lambda r: r.number)]
    want = [avro_wire.fingerprint(avro_wire.schema_text(v)) for v in order]
    return [] if got == want else [f"the registry's numbers do not mean {list(order)}"]


def verify_problems(name: str, code: int, report: Mapping[str, Any]) -> list[str]:
    return judge.rule_problems(name, code, rule_verdicts(dict(report)), must_also=("R16",))


def refusal_problems(rec: Mapping[str, Any], says: str) -> list[str]:
    p = []
    if rec["exit_code"] != 2 or rec["oom_killed"]:
        p.append(f"NOT REFUSED: exit {rec['exit_code']}, expected 2")
    text = rec["refused"] or ""
    p += [f"the refusal does not say {x!r}" for x in (says, "WHAT TO DO NEXT")
          if x not in text]
    if rec["queries_started"]:
        p.append(f"queries started before the refusal: {rec['queries_started']}")
    if rec["files_changed"]:
        p.append(f"the refused start wrote: {rec['files_changed'][:5]}")
    return p


# --- the run --------------------------------------------------------------------------------------

def refused_start(ops: Any) -> dict[str, Any]:
    """Start the job and wait until it has ended or runs; what it said and which files it wrote."""
    files, t0 = ops.files(), ops.now()
    name = ops.start()
    wait(ops, lambda: not ops.state(name).get("Running") or sr.both_started(ops.logs(name)),
         sr.START_TIMEOUT_S, "the start is refused")
    waited, st = round(ops.now() - t0, 1), ops.state(name)
    if st.get("Running"):
        ops.stop(name)
    rec = {"exit_code": st.get("ExitCode") if not st.get("Running") else None, "after_s": waited,
           "oom_killed": bool(st.get("OOMKilled")), **sr.log_facts(ops.logs(name)),
           "files_changed": sr.changed_files(files, ops.files())}
    ops.remove(name)
    return rec


def the_faults(ops: Any, name: str, ev: dict[str, Any]) -> Manifest:
    """Step 3: the registry dies, then Kafka is away, both while a run is being sent."""
    proc = ops.send("faults")
    ops.sleep(8.0)
    ops.registry_kill()
    before = sum(ops.committed().values())

    def went_on() -> bool:
        running(ops, name)
        return sum(ops.committed().values()) > before
    waited = wait(ops, went_on, 60, "the job reads on without the registry")
    must(["the registry still answers"] if ops.registry_answers() else [])
    t0 = ops.now()
    ops.kafka_stop()
    ops.sleep(KAFKA_DOWN_S)
    ops.kafka_start()
    down = round(ops.now() - t0, 1)
    m = ops.sent("faults", proc)
    ev["faults"] = {"read_on_after_s": waited, "kafka_away_s": down,
                    "job_survived_kafka": bool(ops.state(name).get("Running"))}
    return m


def play(ops: Any, ev: dict[str, Any]) -> None:
    """The whole test; fills `ev`. Raises Abort at the first problem."""
    say(f"[1/7] topic {ops.topic}; the first start without a registry must be refused")
    ops.preflight()
    live = ev["live_before"] = ops.live_state()
    ops.create_topic()
    ops.registry_stop()
    must(["the registry still answers"] if ops.registry_answers() else [])
    ev["no_registry"] = refused_start(ops)
    must(refusal_problems(ev["no_registry"], "holds no schema yet"))
    say("      refused, nothing written. Now a registry that knows version 1; the job starts")
    ops.registry_up("a")
    must(number_problems(ops.register([1]), [1]))
    name = begin(ops)
    runs: dict[str, Manifest] = {}

    say("[2/7] JSON with bad data beside Avro")
    procs = {n: ops.send(n) for n in ("json", "avro")}
    runs |= {n: ops.sent(n, p) for n, p in procs.items()}
    read_all(ops, name)

    say("[3/7] an Avro run; the registry is killed, then Kafka is away for a while")
    runs["faults"] = the_faults(ops, name, ev)
    if not ev["faults"]["job_survived_kafka"]:       # allowed, D4.8: its restart policy is "no"
        end_of = ops.state(name)
        must([f"the job ended with {end_of}"] if end_of.get("ExitCode") != 1 else [])
        ops.remove(name)
        name = begin(ops)
    read_all(ops, name)
    say(f"      {ev['faults']}")

    say("[4/7] version 2 is registered, version 3 is refused")
    before = ops.end_offsets()
    ops.registry_up("a")
    ev["numbers"] = {r.number: r.version for r in ops.register([2])}
    ev["v3"] = ops.register_v3()
    must([f"version 3: {ev['v3']}"] if not ev["v3"].startswith("refused") else [])
    must(number_problems(ops.register([1, 2]), [1, 2]))
    must(["something was sent"] if ops.end_offsets() != before else [])

    say("[5/7] version 2 is sent before the job knows it, beside version 1; the job is killed")
    procs = {n: ops.send(n) for n in ("old", "new")}

    def met_v2() -> bool:
        running(ops, name)
        return any(r["decode_error"] == UNKNOWN and r["schema_id"] in ev["numbers"]
                   for r in ops.rows("BRONZE_PATH", ["decode_error", "schema_id"]))
    # In bronze, not in the dead letters: silver needs 20 to 25 s a batch, and the kill should come
    # while both versions are still being sent.
    ev["met_version_2_after_s"] = wait(ops, met_v2, 90, "the job meets version 2 and has no schema")
    must([] if all(p.poll() is None for p in procs.values()) else
         ["the sending was over before the kill: it did not hit the change of versions"])
    end(ops, name, ev, "kill")
    name = begin(ops)
    runs |= {n: ops.sent(n, p) for n, p in procs.items()}
    runs["after"] = ops.sent("after", ops.send("after"))
    must(avro_damage_problems(runs["after"]))
    read_all(ops, name)
    end(ops, name, ev)
    dlq = ops.rows("DLQ", ["kafka_partition", "kafka_offset", "reason_code"])
    ev["dead_letters"] = {n: dead_letters(m, dlq) for n, m in runs.items()}
    say(f"      dead letters: {ev['dead_letters']}")
    must(straight_problems(runs["after"], ev["dead_letters"]["after"]))

    say("[6/7] the replay heals; every run is judged")
    rep = ev["replay"] = ops.replay(f"heal-{ops.stamp.lower()}")
    must([f"the replay ended with {rep['exit_code']}: {rep['refused'] or rep['replay']}"]
         if rep["exit_code"] != 0 else [])
    say(f"      {(rep['replay'] or {}).get('counts')}")
    tables = ops.tables()
    ev["counts"] = {n: judge.count_run(judge.SentRun(
        n, good_ids(m), m.messages_delivered,
        {p: (r.min, r.max) for p, r in (m.kafka_offsets or {}).items()}), tables)
        for n, m in runs.items()}
    # Two runs that were sent at the same time lie among each other: count both together.
    together = {"json": "avro", "avro": "json", "old": "new", "new": "old"}
    problems = judge.lake_problems(tables)
    for n, c in ev["counts"].items():
        if n in together:
            c["bronze_rows"] = c["messages"]                    # verify counts these by id
        problems += judge.count_problems(c)
    with ThreadPoolExecutor(2) as pool:                         # 2 x 2.5 GiB; the job is stopped
        done = dict(zip(runs, pool.map(ops.verify, runs.values()), strict=True))
    ev["verify"] = {n: {"exit_code": c, "rules": rule_verdicts(r),
                        "r16": ((r.get("silver") or {}).get("dlq") or {}).get("r16")}
                    for n, (c, r) in done.items()}
    for n, (c, r) in done.items():
        problems += verify_problems(n, c, r)
        say(f"      {n}: verify {r.get('result')}, R16 {ev['verify'][n]['rules'].get('R16')}")
    must(problems)

    say("[7/7] the registry has forgotten everything and gives the numbers the other way round")
    ops.registry_up("b")
    must(number_problems(ops.register([2, 1]), [2, 1]))
    ev["swap"] = refused_start(ops)
    must(refusal_problems(ev["swap"], "means another schema now"))
    say("      refused, nothing written. The old registry again:")
    ops.registry_up("a")
    end(ops, begin(ops), ev)

    ev["live_after"] = ops.live_state()
    must([f"the live topic or lake changed: {live} -> {ev['live_after']}"]
         if ev["live_after"] != live else [])
    say(f"      started; the live topic is unchanged; {ops.topic} and {ops.root} are kept")


def main(argv: list[str] | None = None, make_ops: Any = Ops) -> int:
    p = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    p.add_argument("--topic", default=os.environ.get("TOPIC_NAME", "game-events"),
                   help="the live topic, which must not change")
    p.add_argument("--evidence-dir", type=Path, default=Path("data/e2e"))
    args = p.parse_args(argv)
    t0, stamp = time.monotonic(), datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    ev: dict[str, Any] = {"scenario": "smoke-avro", "started": stamp}
    code, error, ops = 0, None, make_ops(args.topic, stamp)
    try:
        play(ops, ev)
    except Abort as exc:
        code, error = exc.code, exc.short
        say(f"\nFAIL (exit {code}): {exc}")
    except (CommandError, OSError, ValueError) as exc:
        code, error = EXIT_STOP if "live_before" in ev else EXIT_SETUP, repr(exc)
        say(f"\nFAIL (exit {code}): {error}")
    except KeyboardInterrupt:
        code, error = 130, "interrupted"
    finally:
        for stop in (ops.stop_jobs, ops.registry_stop):
            with contextlib.suppress(CommandError):
                stop()
    ev.update(exit_code=code, error=error, total_s=round(time.monotonic() - t0, 1))
    args.evidence_dir.mkdir(parents=True, exist_ok=True)
    path = args.evidence_dir / f"smoke_avro_{stamp}.json"
    path.write_text(json.dumps(ev, indent=1, default=str) + "\n", encoding="utf-8")
    out = {"scenario": "smoke-avro", "result": "PASS" if code == 0 else "FAIL", "exit_code": code,
           "error": error, **{k: ev[k] for k in ("faults", "numbers", "v3", "dead_letters")
                              if k in ev}, "evidence": str(path), "total_s": ev["total_s"]}
    say(f"SUMMARY {json.dumps(out, separators=(',', ':'), default=str)}")
    return code


if __name__ == "__main__":
    sys.exit(main())
