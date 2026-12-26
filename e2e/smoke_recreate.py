"""make smoke-recreate: a deleted and recreated Kafka topic is refused (slice 8b, D4.9).

Everything happens on a scratch topic (game-events-p4-recreate, 6 partitions) and a scratch lake
(data/scratch/p4-recreate/<time>/). The live topic, lake and job container are not touched; the
live job must be stopped. The job runs in containers of its own, through `docker compose run`
with other paths and another topic; no compose file changes.

    1. create the topic, send R1, start the job: it stores the topic's ID; stop
    2. start again on the same topic: the ID is equal, the job starts (the check does not
       refuse everything); stop
    3. delete the topic, create it again (new ID), send R2; start: REFUSED, exit 2, and no file
       of the lake or the checkpoints has changed
    4. what Spark does without the refusal, each on its own copy of the scratch lake, with a
       test-only switch that works for scratch checkpoints only:
       a. the new topic is shorter than the old offsets
       b. after R3 it has grown past them

A STOP (exit 5): the start in step 3 is not refused or wrote something; step 1 or 2 fails; bronze
has one Kafka offset twice; the live topic or lake changed. REPORTED, never a failure: what
Spark does in step 4.

The three runs have fixed seeds whose matches all go to partition 0 (pinned in
tests/unit/test_smoke_recreate.py), so the offsets are known: R1 is 0-12, R2 is 0-4 of the new
topic, R3 is 5-19. The scratch topic and folder are kept. The next run deletes and recreates the
topic; `delete_topic` refuses every other name.

Exit codes: 0 pass, 2 it could not begin, 5 a check failed.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sys
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from common import avro_wire, delta_log
from common.manifest_reader import Manifest, load_manifest
from common.registry import (
    DEFAULT_URL,
    Registry,
    RegistryRefused,
    RegistryUnavailable,
    register_ours,
)
from common.topic_id import canonical_topic_id
from e2e import catchup
from e2e import faults_check as fc
from e2e import smoke_stop as ss
from e2e.docker_ops import (
    COMPOSE,
    CommandError,
    container_state,
    run,
    run_simulator,
    run_verify,
    service_running,
)
from e2e.orchestrator import EXIT_SETUP, KAFKA_CONTAINER, Abort, say
from streaming.status import read_status
from streaming.topic_guard import CHECK_OFF_VAR, FILE_NAME

EXIT_STOP = 5
BOOTSTRAP = "localhost:9092"
SCRATCH_TOPIC = "game-events-p4-recreate"
PARTITIONS = 6                                  # as the live topic
SCRATCH = Path("scratch/p4-recreate")           # under data/ here, under /data in the job
MANIFESTS = Path("manifests/p4-recreate")
CONFIG = "simulator/config.smoke.yaml"
RUNS = {"R1": (8116, 2), "R2": (8117, 1), "R3": (8118, 2)}      # name -> (seed, matches)
START_TIMEOUT_S = 240.0
TOPIC_TIMEOUT_S = 60.0
JOB_ENV = {                                     # what docker-compose.yml sets, under the folder
    "BRONZE_PATH": "lake/bronze/game_events", "BRONZE_CHECKPOINT_PATH": "checkpoints/bronze",
    "STATUS_PATH": "status/bronze.json", "SILVER_PATH": "lake/silver/game_events",
    "SILVER_CONTROL_PATH": "lake/_control/silver_batches",
    "SILVER_LATE_PATH": "lake/silver/late_events", "SILVER_CHECKPOINT_PATH": "checkpoints/silver",
    "SILVER_STATUS_PATH": "status/silver.json"}
BRONZE, CHECKPOINT = JOB_ENV["BRONZE_PATH"], JOB_ENV["BRONZE_CHECKPOINT_PATH"]


# --- the topic ---------------------------------------------------------------------------------

def _admin() -> Any:
    from confluent_kafka.admin import AdminClient

    return AdminClient({"bootstrap.servers": BOOTSTRAP})


def delete_topic(name: str, make_admin: Any = _admin) -> None:
    """Delete the scratch topic. Every other name is refused before Kafka is contacted: this
    is the only code in the project that deletes a topic."""
    if name != SCRATCH_TOPIC:
        raise ValueError(f"refusing to delete topic {name!r}: only {SCRATCH_TOPIC!r} may be "
                         "deleted")
    admin = make_admin()                        # held until the answer is read
    admin.delete_topics([name], operation_timeout=30)[name].result(timeout=60)


# --- the outside world (faked in the unit tests) -------------------------------------------------

class Ops:
    """Everything the harness does to Docker, Kafka and the scratch folder."""

    def __init__(self, live_topic: str, stamp: str) -> None:
        self.live_topic, self.stamp, self.n = live_topic, stamp, 0

    now = staticmethod(time.time)
    sleep = staticmethod(time.sleep)

    def preflight(self) -> None:
        if os.environ.get("COMPOSE_FILE"):
            raise Abort(EXIT_SETUP, "COMPOSE_FILE is set: refusing")
        if self.live_topic == SCRATCH_TOPIC:
            raise Abort(EXIT_SETUP, "TOPIC_NAME is the scratch topic: refusing")
        if not container_state(KAFKA_CONTAINER).running:
            raise Abort(EXIT_SETUP, "Kafka is not running; run `make up`")
        if service_running("spark"):
            raise Abort(EXIT_SETUP, "the job is running; stop it first (make spark-stop)")

    def live_state(self) -> dict[str, Any]:
        """What must be the same afterwards: the live topic and the live lake."""
        return {"topic_id": self.topic_id(self.live_topic),
                "end_offsets": ss.kafka_offsets(self.live_topic, "-1"),
                "lake": asdict(ss.snapshot(Path("data")))}

    def topic_id(self, name: str) -> str | None:
        """The topic's ID; None if there is no such topic."""
        from confluent_kafka import KafkaError, KafkaException, TopicCollection

        admin = _admin()
        try:
            return canonical_topic_id(str(admin.describe_topics(
                TopicCollection([name]))[name].result(timeout=30).topic_id))
        except KafkaException as exc:
            if exc.args[0].code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                return None
            raise CommandError(f"cannot read the ID of {name!r}: {exc}") from exc

    def create_topic(self) -> None:
        from confluent_kafka.admin import NewTopic

        admin = _admin()
        admin.create_topics([NewTopic(SCRATCH_TOPIC, PARTITIONS, 1)])[SCRATCH_TOPIC].result(
            timeout=60)

    def delete_topic(self) -> None:
        delete_topic(SCRATCH_TOPIC)

    def register(self) -> None:
        """The schemas for this topic: `make registry-up` registers them for the live one only."""
        if os.environ.get("SIM_MESSAGE_FORMAT") == "json":
            return
        try:
            register_ours(Registry(os.environ.get("SCHEMA_REGISTRY_URL") or DEFAULT_URL),
                          SCRATCH_TOPIC, list(avro_wire.versions()))
        except (RegistryUnavailable, RegistryRefused) as exc:
            raise Abort(EXIT_SETUP, f"the registry did not take the schemas for {SCRATCH_TOPIC} "
                                    f"(does it run? make registry-up): {exc}") from exc

    def send(self, name: str) -> Manifest:
        self.register()
        seed, matches = RUNS[name]
        folder = MANIFESTS / self.stamp
        res = run_simulator(CONFIG, seed, ["--matches", str(matches), "--topic", SCRATCH_TOPIC,
                                           "--manifest-dir", folder.as_posix()], stream=False)
        found = list(folder.glob(f"run_*_seed{seed}.json"))
        if res.returncode != 0 or len(found) != 1:
            raise Abort(EXIT_SETUP, f"the simulator run {name} failed (exit {res.returncode}, "
                                    f"manifests {found}): {(res.stdout + res.stderr)[-400:]}")
        return load_manifest(found[0])

    def folder(self, lake: str) -> Path:
        return Path("data") / SCRATCH / self.stamp / lake

    def start(self, lake: str, check_off: bool) -> str:
        """Start the job on that scratch lake in a new container; its name."""
        self.n += 1
        name = f"valkyrie-recreate-{self.stamp.lower()}-{self.n}"
        self.folder(lake).mkdir(parents=True, exist_ok=True)
        inside = f"/data/{SCRATCH.as_posix()}/{self.stamp}/{lake}"
        env = {"TOPIC_NAME": SCRATCH_TOPIC, "BRONZE_ALLOW_REBUILD": "0",
               "SILVER_ALLOW_REBUILD": "0",
               **{k: f"{inside}/{rel}" for k, rel in JOB_ENV.items()},
               **({CHECK_OFF_VAR: "1"} if check_off else {})}
        res = run([*COMPOSE, "--profile", "spark", "run", "-d", "-T", "--no-deps", "--name", name,
                   *(x for k, v in env.items() for x in ("-e", f"{k}={v}")), "spark"],
                  timeout=120)
        if res.returncode != 0:
            raise Abort(EXIT_SETUP, f"could not start the job: {res.stderr.strip()[-300:]}")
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

    def remove(self, name: str) -> None:
        """Remove this harness's own ended container (its log is in the evidence)."""
        run(["docker", "rm", name], timeout=30)

    def copy(self, lake: str, to: str) -> None:
        shutil.copytree(self.folder(lake), self.folder(to))

    def files(self, lake: str) -> dict[str, str]:
        root = self.folder(lake)
        return {str(f.relative_to(root)): hashlib.sha256(f.read_bytes()).hexdigest()
                for f in sorted(root.rglob("*")) if f.is_file()}

    def stored_id(self, lake: str) -> str | None:
        f = self.folder(lake) / CHECKPOINT / FILE_NAME
        return json.loads(f.read_text(encoding="utf-8"))["topic_id"] if f.exists() else None

    def status_id(self, lake: str) -> str | None:
        return (read_status(self.folder(lake) / JOB_ENV["STATUS_PATH"]) or {}).get("topic_id")

    def committed(self, lake: str) -> dict[int, int]:
        return ss.bronze_end_offsets(self.folder(lake) / CHECKPOINT, SCRATCH_TOPIC) or {}

    def bronze_rows(self, lake: str) -> list[tuple[int, int, str | None]]:
        """(partition, offset, event_id) of every row of that bronze table."""
        table = self.folder(lake) / BRONZE
        if delta_log.current_version(table) is None:
            return []
        return [(r["kafka_partition"], r["kafka_offset"], r["event_id"]) for r in fc.live_rows(
            table, ["kafka_partition", "kafka_offset", "event_id"])]

    def verify(self, lake: str, m: Manifest) -> dict[str, Any]:
        """Bronze's part of verify on that scratch lake."""
        table = f"/data/{SCRATCH.as_posix()}/{self.stamp}/{lake}/{BRONZE}"
        res = run_verify(m.path.as_posix(), ["--layer", "bronze", "--table-path", table])
        try:
            rep = json.loads(res.stdout)
        except ValueError as exc:
            raise CommandError(f"verify gave no report (exit {res.returncode}): "
                               f"{(res.stdout + res.stderr)[-300:]}") from exc
        return {k: rep.get(k) for k in ("result", "expected_unique_ids", "found_unique_ids",
                                        "missing_ids", "duplicate_kafka_offsets")}


# --- judging (pure) ----------------------------------------------------------------------------

def log_facts(lines: Sequence[str]) -> dict[str, Any]:
    """What a start did about the topic's ID, from the job's own log lines."""
    def has(text: str) -> bool:
        return any(text in x for x in lines)

    refused = ss.records(lines, "start-up refused")
    return {"stored": has("topic ID stored with a new checkpoint"),
            "not_checked": has("THIS START WAS NOT CHECKED"),
            "same": has("topic ID checked: the same topic"),
            "check_off": has("TEST ONLY: the topic was recreated"),
            "refused": json.dumps(refused[0], ensure_ascii=False) if refused else None,
            "offset_was_changed": has("offset was changed"),
            "queries_started": sorted({str(r.get("name"))
                                       for r in ss.records(lines, "query started")})}


def offsets_twice(rows: Sequence[tuple[int, int, str | None]]) -> list[str]:
    twice = [k for k, n in Counter((p, o) for p, o, _ in rows).items() if n > 1]
    return [f"bronze has {len(twice)} Kafka offsets twice: {sorted(twice)[:5]}"] if twice else []


def clean_problems(rec: Mapping[str, Any], what: str) -> list[str]:
    """A start that must work: both queries started, then a graceful stop."""
    p = []
    if rec["refused"]:
        p.append(f"{what}: refused: {rec['refused'][:300]}")
    if rec["queries_started"] != ["bronze", "silver"]:
        p.append(f"{what}: queries started: {rec['queries_started']}")
    if rec["exit_code"] != 0 or rec["oom_killed"]:
        p.append(f"{what}: exit {rec['exit_code']}, OOM {rec['oom_killed']}, expected a clean 0")
    return p


def first_problems(rec: Mapping[str, Any]) -> list[str]:
    """Step 1: the ID was stored, and Kafka, the file, the manifest and the job's status file
    all say the same one. R1 is in bronze."""
    p = clean_problems(rec, "first start")
    ids = rec["ids"]
    if not ids["kafka"] or len(set(ids.values())) != 1:
        p.append(f"first start: the topic IDs differ: {ids}")
    if not rec["stored"]:
        p.append("first start: the job did not log that it stored the ID")
    if rec["verify"]["result"] != "PASS":
        p.append(f"R1 on the scratch lake: verify {rec['verify']}")
    return p


def same_problems(rec: Mapping[str, Any]) -> list[str]:
    p = clean_problems(rec, "second start, same topic")
    if not rec["same"]:
        p.append("second start: the job did not log that it compared the ID")
    return p


def refusal_problems(rec: Mapping[str, Any], old: str, new: str) -> list[str]:
    """Step 3: exit 2, a message with both IDs and what to do next, and nothing written."""
    p = []
    if old == new:
        p.append(f"the recreated topic has the old ID {old}: nothing was tested")
    if rec["exit_code"] != 2 or rec["oom_killed"]:
        p.append(f"NOT REFUSED: exit {rec['exit_code']}, expected 2")
    text = rec["refused"] or ""
    p += [f"the refusal does not say {x!r}" for x in (old, new, "WHAT TO DO NEXT")
          if x not in text]
    if rec["queries_started"]:
        p.append(f"queries started before the refusal: {rec['queries_started']}")
    if rec["files_changed"]:
        p.append(f"the refused start wrote: {rec['files_changed'][:5]}")
    return p


def changed_files(before: Mapping[str, str], after: Mapping[str, str]) -> list[str]:
    return sorted(f for f in set(before) | set(after) if before.get(f) != after.get(f))


def expected_loss(old_end: Mapping[int, int], m: Manifest) -> int:
    """How many of the run's messages lie below the offsets that the old checkpoint reads on
    from: Spark would skip them."""
    return sum(max(0, min(r.max + 1, old_end.get(p, 0)) - r.min)
               for p, r in (m.kafka_offsets or {}).items())


# --- the run -----------------------------------------------------------------------------------

def one_start(ops: Any, lake: str, until: Any, check_off: bool = False) -> dict[str, Any]:
    """Start the job on `lake`. Once `until(lines)` holds it is stopped gracefully; it may
    also end on its own before that. Its log goes into the evidence, its container away."""
    name, began, stopped = ops.start(lake, check_off), ops.now(), False
    try:
        while (st := ops.state(name)).get("Running"):
            if until(ops.logs(name)):
                stopped = True
                ops.stop(name)
                st = ops.state(name)
                break
            if ops.now() - began > START_TIMEOUT_S:
                raise Abort(EXIT_STOP, f"{name}: not where it should be after "
                                       f"{START_TIMEOUT_S:.0f} s")
            ops.sleep(1.0)
        lines = ops.logs(name)
    except BaseException:
        ops.stop(name)                          # never leave it running; kept for a look
        raise
    ops.remove(name)
    return {"lake": lake, "check_off": check_off, "exit_code": st.get("ExitCode"),
            "oom_killed": bool(st.get("OOMKilled")), "stopped_by_harness": stopped,
            "took_s": round(ops.now() - began, 1), **log_facts(lines), "log": lines}


def both_started(lines: Sequence[str]) -> bool:
    return log_facts(lines)["queries_started"] == ["bronze", "silver"]


def has_read(ops: Any, lake: str, end: Mapping[int, int]) -> Any:
    """Both queries run, and bronze has committed up to `end`."""
    def check(lines: Sequence[str]) -> bool:
        got = ops.committed(lake) if both_started(lines) else {}
        return bool(got) and all(got.get(p, 0) >= o for p, o in end.items())
    return check


def ran_for(ops: Any, seconds: float) -> Any:
    """Both queries have been running for that long (a start that should end on its own)."""
    since: list[float] = []

    def check(lines: Sequence[str]) -> bool:
        if both_started(lines) and not since:
            since.append(ops.now())
        return bool(since) and ops.now() - since[0] > seconds
    return check


def ends(*runs: Manifest) -> dict[int, int]:
    """The topic's end offsets after these runs."""
    out: dict[int, int] = {}
    for m in runs:
        for p, r in (m.kafka_offsets or {}).items():
            out[p] = max(out.get(p, 0), r.max + 1)
    return out


def new_topic(ops: Any) -> str:
    """Create the scratch topic, deleting an existing one first; its ID."""
    if ops.topic_id(SCRATCH_TOPIC) is not None:
        ops.delete_topic()
        t0 = ops.now()
        while ops.topic_id(SCRATCH_TOPIC) is not None:
            if ops.now() - t0 > TOPIC_TIMEOUT_S:
                raise Abort(EXIT_SETUP, f"{SCRATCH_TOPIC} is still there after its deletion")
            ops.sleep(0.5)
    ops.create_topic()
    t0 = ops.now()
    while (found := ops.topic_id(SCRATCH_TOPIC)) is None:
        if ops.now() - t0 > TOPIC_TIMEOUT_S:
            raise Abort(EXIT_SETUP, f"{SCRATCH_TOPIC} was not created")
        ops.sleep(0.5)
    return found


def must(problems: Sequence[str]) -> None:
    if problems:
        raise Abort(EXIT_STOP, "\n  ".join(problems), short="; ".join(problems))


def play(ops: Any, ev: dict[str, Any]) -> None:
    """The whole test; fills `ev`. Raises Abort at the first problem."""
    say("[1/6] preconditions")
    ops.preflight()
    live = ev["live_before"] = ops.live_state()

    say(f"[2/6] topic {SCRATCH_TOPIC}, run R1, the job's first start stores the topic's ID")
    old = ev["old_id"] = new_topic(ops)
    r1 = ops.send("R1")
    old_end = ends(r1)
    rec = ev["first"] = one_start(ops, "base", has_read(ops, "base", old_end))
    rec["ids"] = {"kafka": old, "file": ops.stored_id("base"), "manifest": r1.topic_id,
                  "status_file": ops.status_id("base")}
    rec["verify"] = ops.verify("base", r1)
    say(f"      ID {old}; bronze read up to {old_end}; verify {rec['verify']['result']}")
    must(first_problems(rec) + offsets_twice(ops.bronze_rows("base")))

    say("[3/6] the same topic again: the job must start")
    rec = ev["same"] = one_start(ops, "base", both_started)
    must(same_problems(rec))

    say("[4/6] the topic is deleted and created again, run R2: the job must refuse")
    new = ev["new_id"] = new_topic(ops)
    r2 = ops.send("R2")
    before = ops.files("base")
    rec = ev["refused"] = one_start(ops, "base", both_started)
    rec["files_changed"] = changed_files(before, ops.files("base"))
    rec["files"] = len(before)
    say(f"      ID {old} -> {new}; exit {rec['exit_code']} after {rec['took_s']} s; "
        f"{len(rec['files_changed'])} of {len(before)} files changed")
    must(refusal_problems(rec, old, new))

    say("[5/6] REPORTED: without the refusal, the new topic shorter than the old offsets")
    ops.copy("base", "shorter")
    rows = ops.bronze_rows("base")
    rec = ev["shorter"] = one_start(ops, "shorter", ran_for(ops, 60.0), True)
    now = ops.bronze_rows("shorter")
    rec.update(topic_end=ends(r2), old_end=old_end, new_rows=len(now) - len(rows),
               as_expected=rec["exit_code"] == 1 and rec["offset_was_changed"]
               and len(now) == len(rows))
    say(f"      exit {rec['exit_code']}, 'offset was changed' logged: "
        f"{rec['offset_was_changed']}, {rec['new_rows']} new rows; as expected: "
        f"{rec['as_expected']}")
    must(offsets_twice(now))

    say("[6/6] REPORTED: the same after run R3, the new topic grown past the old offsets")
    r3 = ops.send("R3")
    end = ends(r2, r3)
    if any(end.get(p, 0) < o for p, o in old_end.items()):
        raise Abort(EXIT_SETUP, f"the new topic did not grow past {old_end}: {end}")
    ops.copy("base", "grown")
    rec = ev["grown"] = one_start(ops, "grown", has_read(ops, "grown", end), True)
    want = {"R2": expected_loss(old_end, r2), "R3": expected_loss(old_end, r3)}
    in_bronze = {e for _, _, e in ops.bronze_rows("grown")}
    rec.update(topic_end=end, old_end=old_end, expected_missing=want,
               missing={n: len(m.event_ids - in_bronze) for n, m in (("R2", r2), ("R3", r3))},
               verify={n: ops.verify("grown", m) for n, m in (("R2", r2), ("R3", r3))},
               catch_up_guard=asdict(catchup.check_topic_id(r3.version, r3.topic_id,
                                                            ops.status_id("grown"))))
    rec["as_expected"] = (rec["exit_code"] == 0 and rec["missing"] == want
                          and all(rec["verify"][n]["missing_ids"] == k and
                                  rec["verify"][n]["result"] == "FAIL" for n, k in want.items())
                          and rec["catch_up_guard"]["verdict"] == "refused")
    say(f"      exit {rec['exit_code']}, no error; ids never read: {rec['missing']} (verify: "
        f"{ {n: v['missing_ids'] for n, v in rec['verify'].items()} }); the catch-up guard: "
        f"{rec['catch_up_guard']['verdict']}; as expected: {rec['as_expected']}")
    must(offsets_twice(ops.bronze_rows("grown")))

    ev["live_after"] = ops.live_state()
    if ev["live_after"] != live:
        must([f"the live topic or lake changed: {live} -> {ev['live_after']}"])
    say(f"      live topic and lake unchanged; the scratch topic and data/{SCRATCH} are kept")


def summary_of(ev: Mapping[str, Any]) -> dict[str, Any]:
    keys = ("exit_code", "took_s", "ids", "files_changed", "as_expected", "missing",
            "expected_missing", "topic_end", "old_end", "new_rows")
    return {"scenario": "smoke-recreate", "old_id": ev.get("old_id"), "new_id": ev.get("new_id"),
            **{s: {k: ev[s][k] for k in keys if k in ev[s]}
               for s in ("first", "same", "refused", "shorter", "grown") if s in ev}}


def main(argv: list[str] | None = None, make_ops: Any = Ops) -> int:
    p = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    p.add_argument("--topic", default=os.environ.get("TOPIC_NAME", "game-events"),
                   help="the live topic, which must not change")
    p.add_argument("--evidence-dir", type=Path, default=Path("data/e2e"))
    args = p.parse_args(argv)
    t0, stamp = time.monotonic(), datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    ev: dict[str, Any] = {"scenario": "smoke-recreate", "started": stamp}
    code, error = 0, None
    try:
        play(make_ops(args.topic, stamp), ev)
    except Abort as exc:
        code, error = exc.code, exc.short
        say(f"\nFAIL (exit {code}): {exc}")
    except (CommandError, OSError, ValueError) as exc:
        code, error = (EXIT_STOP if "first" in ev else EXIT_SETUP), repr(exc)
        say(f"\nFAIL (exit {code}): {error}")
    except KeyboardInterrupt:
        code, error = 130, "interrupted"
    ev.update(exit_code=code, error=error, total_s=round(time.monotonic() - t0, 1))
    args.evidence_dir.mkdir(parents=True, exist_ok=True)
    path = args.evidence_dir / f"smoke_recreate_{stamp}.json"
    path.write_text(json.dumps(ev, indent=1, default=str) + "\n", encoding="utf-8")
    out = {**summary_of(ev), "result": "PASS" if code == 0 else "FAIL", "exit_code": code,
           "error": error, "evidence": str(path), "total_s": ev["total_s"]}
    say(f"SUMMARY {json.dumps(out, separators=(',', ':'), default=str)}")
    return code


if __name__ == "__main__":
    sys.exit(main())
