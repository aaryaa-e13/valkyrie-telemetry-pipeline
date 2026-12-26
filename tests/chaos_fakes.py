"""A fake streaming job, simulator, Kafka and lake for the chaos harness's tests.

The fake job logs its start-up, moves everything that was sent into the lake once it has run
for 55 s, and is stopped like a container. `plant` holds the faults a test plants."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from common.manifest_reader import BadCopies, BadCopyEntry, Manifest, OffsetRange
from e2e import chaos_judge
from e2e import chaos_plan as plan
from e2e.orchestrator import EXIT_SETUP, Abort
from e2e.smoke_stop import Snapshot

QUERY = {"bronze": 30.0, "silver": 35.0}            # "query started", seconds after a start
CATCH_UP_S = 55.0
RULES = {"result": "PASS", **{r: "PASS" for r in chaos_judge.MUST_PASS},
         "R4": "PASS", "R5": "PASS", "R11": "PASS", "R15": "PASS"}


def docker_prints(t: float) -> str:
    """Epoch seconds as Docker prints a State time: nine fraction digits and "Z". Not isoformat(),
    whose "+00:00" real Docker never sends (WHAT_BROKE, the time zone entry of Phase 4)."""
    return f"{datetime.fromtimestamp(t, UTC):%Y-%m-%dT%H:%M:%S.%f}000Z"


class FakeSend:
    """The long run: `n` messages, evenly over `lasts_s`."""

    def __init__(self, ops: FakeOps, seed: int, n: int, lasts_s: float) -> None:
        self.ops, self.seed, self.n = ops, seed, n
        self.began, self.lasts, self.sent = ops.t, lasts_s, 0
        ops.long = self

    def trickle(self) -> None:
        due = min(self.n, int(self.n * (self.ops.t - self.began) / self.lasts))
        for i in range(self.sent, due):
            self.ops.kafka.append((len(self.ops.kafka), f"{self.seed}-{i}"))
        self.sent = max(self.sent, due)

    def running(self) -> bool:
        return self.ops.t < self.began + self.lasts

    def finish(self, failures_ok: bool = False) -> Manifest:
        while self.running():
            self.ops.sleep(5.0)
        self.trickle()
        return self.ops.manifest(self.seed, self.n, 0)


class FakeGated:
    """The pair run: its bad copies at once, its valid copies on `release`."""

    def __init__(self, ops: FakeOps, seed: int) -> None:
        self.ops, self.seed, self.killed = ops, seed, False
        self.released = False

    def wait_phase1(self) -> dict[str, Any]:
        ids = [f"{self.seed}-{i}" for i in range(4)]
        self.first = len(self.ops.kafka)
        self.ops.kafka += [(self.first + i, "") for i in range(4)]      # "": a bad copy
        self.ops.pending_dlq = list(ids)
        return {"messages": 4, "event_ids": ids}

    def release(self) -> None:
        assert not self.ops.up, "the valid copies must be sent while the job is down"
        self.released = True

    def finish(self) -> Manifest:
        assert self.released
        self.ops.deliver(self.seed, 4)
        m = self.ops.manifest(self.seed, 4, self.first, messages=8)
        copies = {e: BadCopyEntry(e, "m", "kill", "field", "x", "bad", "bad_first", 0,
                                  self.first + i) for i, (_, e) in enumerate(m.event_pairs)}
        self.ops.pair_manifest = replace(
            m, bad_copies=BadCopies(1.0, "bad_first", 4, 4, {"bad": 4}, copies, None))
        return self.ops.pair_manifest

    def kill(self) -> None:
        self.killed = True


class FakeOps:
    MESSAGES = 30                                     # of the long run

    def __init__(self, **plant: Any) -> None:
        self.plant = plant
        self.t, self.up, self.starts, self.started = 1_000_000.0, False, 0, 0.0
        self.exit, self.oom, self.log = 0, False, []
        self.kafka: list[tuple[int, str]] = []        # (offset, event_id)
        self.done = 0                                 # messages the lake holds
        self.batch, self.in_flight = 7, False
        self.lost: set[str] = set()
        self.pending_dlq: list[str] = []
        self.dlq: list[str] = []
        self.rows: dict[str, int] = {}                # event_id -> the batch it came from
        self.gated: FakeGated | None = None
        self.sent_while_up: list[str] = []
        self.long: FakeSend | None = None
        self.backgrounds: list[tuple[int, tuple[str, ...], bool]] = []   # seed, args, job up?
        self.pair_manifest: Manifest | None = None

    # clock and container
    def now(self) -> float:
        return self.t

    def sleep(self, s: float) -> None:
        self.t += s
        self.work()

    def line(self, at: float, msg: str, **kw: Any) -> None:
        ts = datetime.fromtimestamp(self.started + at, UTC).isoformat()
        self.log.append((self.started + at, json.dumps({"ts": ts, "msg": msg, **kw})))

    def preflight(self) -> dict[str, Any]:
        if self.plant.get("not_idle"):
            raise Abort(EXIT_SETUP, "the lake is not idle")
        return {}

    def start(self) -> float:
        assert not self.up
        self.starts += 1
        self.t += 1.0
        self.up, self.started, self.log, self.exit, self.oom = True, self.t, [], 0, False
        self.line(9.0, "start-up step done", step="lease check")
        if self.plant.get("refuse_start") == self.starts:
            self.line(20.0, "start-up refused", reason="planted")
            self.dies_at = self.started + 21.0
        elif self.plant.get("dies_in_start") == self.starts:
            self.dies_at = self.started + 38.0
        else:
            self.dies_at = float("inf")
        for q, at in QUERY.items():
            if self.started + at < self.dies_at:
                self.line(at, "query started", name=q)
        return self.started

    def work(self) -> None:
        if self.long is not None:
            self.long.trickle()
        if self.up and self.t >= self.dies_at:
            self.up, self.exit = False, 1
        if not self.up:
            return
        ran = self.t - self.started
        waiting = self.done < len(self.kafka) or bool(self.pending_dlq)
        self.in_flight = self.in_flight or (waiting and ran > QUERY["silver"])
        if self.in_flight and ran > CATCH_UP_S:
            self.batch += 1
            for _, e in self.kafka[self.done:]:
                if e:
                    self.rows[e] = self.batch
            self.done = len(self.kafka)
            self.dlq += self.pending_dlq
            self.pending_dlq, self.in_flight = [], False

    def fault_env(self) -> list[str]:
        return []

    def state(self) -> dict[str, Any]:
        self.work()
        return {"Running": self.up, "ExitCode": self.exit, "OOMKilled": self.oom,
                "FinishedAt": docker_prints(self.t)}

    def signal(self, signal: str) -> None:
        self.work()
        if not self.up:
            return
        self.up, self.exit = False, 137 if signal == plan.KILL else 0
        if self.plant.get("oom_at_start") == self.starts:
            self.oom = True
        if signal == plan.TERM:
            self.line(self.t - self.started, "stop requested", signal="SIGTERM", during="running")

    def logs(self, since: float) -> list[str]:
        return [x for at, x in self.log if at <= self.t]

    def memory(self) -> Any:
        class M:
            def result(self, oom: bool) -> dict[str, Any]:
                return {"over_thresholds": []}
        return M()

    # Kafka and the lake
    def deliver(self, seed: int, n: int) -> Manifest:
        if self.up:
            self.sent_while_up.append(str(seed))
        first = len(self.kafka)
        self.kafka += [(first + i, f"{seed}-{i}") for i in range(n)]
        self.work()
        return self.manifest(seed, n, first)

    def manifest(self, seed: int, n: int, first: int, messages: int | None = None) -> Manifest:
        messages = messages or n
        return Manifest(Path(f"manifests/run_x_seed{seed}.json"), 5, f"r{seed}", seed, "t", n,
                        tuple(("m", f"{seed}-{i}") for i in range(n)),
                        {0: OffsetRange(first, first + messages - 1, messages)},
                        messages_delivered=messages)

    def snapshot(self) -> Snapshot:
        p = self.batch + 1 if self.in_flight else self.batch
        return Snapshot({"query_id": "q", "P": p, "C": self.batch, "T": self.batch,
                         "txn_known": True},
                        {"query_id": "b", "planned": 3, "committed": 3},
                        {"silver": self.batch, "late": 1, "dlq": 1, "resolutions": 1})

    def cut(self, query_id: str, batch: int) -> dict[str, int | None]:
        return {"silver": batch, "late": 1, "dlq": 1, "resolutions": 1}

    def not_at_rest(self) -> list[str]:
        self.work()
        busy = self.done < len(self.kafka) or self.pending_dlq or self.plant.get("never_rests")
        return ["bronze is behind Kafka"] if busy else []

    def rules_version(self) -> int:
        return int(self.plant.get("rules_version", 3))

    def background_send(self, config: str, seed: int, extra: Any) -> FakeSend:
        assert self.long is None or not self.long.running()      # one sender at a time
        self.background = (config, seed, tuple(extra))
        self.backgrounds.append((seed, tuple(extra), self.up))
        return FakeSend(self, seed, self.MESSAGES, self.plant.get("long_run_s", 500.0))

    def send(self, label: str, config: str, seed: int) -> Manifest:
        return self.deliver(seed, 5)

    def gated_send(self, seed: int) -> FakeGated:
        self.gated = FakeGated(self, seed)
        return self.gated

    def lake_rows(self) -> list[tuple[str, int]]:
        rows = [(e, b) for e, b in self.rows.items() if not e.endswith(self.plant.get("lose", "?"))]
        return rows + [r for r in rows if r[0].endswith(self.plant.get("double", "?"))]

    def pair_tables(self) -> dict[str, list[dict[str, Any]]]:
        silver = [{"event_id": e, "silver_query_id": "q", "silver_batch_id": b, "origin": None}
                  for e, b in self.lake_rows()]
        return {
            "silver": silver, "late": [],
            "dlq": [{"dlq_key": f"id:{e}", "key_kind": "event_id", "silver_query_id": "q",
                     "silver_batch_id": 8} for e in self.dlq],
            "control": [{"silver_query_id": "q", "batch_id": n, "rejected_dup_of_accepted": 0,
                         "dup_of_dlq": 0, "late_dup_of_dlq": 0} for n in range(self.batch + 1)],
            "resolutions": [{"dlq_key": f"id:{r['event_id']}", "event_id": r["event_id"],
                             "resolved_by": "valid_copy", "resolved_to": "silver",
                             "replay_id": None, "resolved_query_id": "q",
                             "resolved_batch_id": r["silver_batch_id"]}
                            for r in silver if r["event_id"] in self.dlq
                            and not self.plant.get("no_resolutions")]}

    def tables(self) -> chaos_judge.Tables:
        return chaos_judge.Tables(
            bronze=[(0, o) for o, _ in self.kafka], silver=[e for e, _ in self.lake_rows()],
            late=[], open_dlq=[], control=[("q", n) for n in range(self.batch + 1)])

    def lake_state(self) -> dict[str, Any]:
        return {}

    def verify(self, m: Manifest) -> tuple[int, dict[str, Any]]:
        bad = self.plant.get("rules") or {}
        return (1 if bad else 0), {"rules": {**RULES, **bad}}

    def gold(self, m: Manifest) -> tuple[list[str], dict[str, Any]]:
        self.gold_on = m.seed
        return ([self.plant["gold"]] if self.plant.get("gold") else []), {}
