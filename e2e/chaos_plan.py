"""The chaos rounds' plan: seeds, stop schedules, data slots, coverage rule (Phase 4, D4.7, D4.8).

Pure: no Docker, no clock. Everything random comes from `Random(seed)` with the seeds below,
which were committed before any round ran. `python -m e2e.chaos --round N --dry-run` prints a
round's plan; tests/chaos/test_chaos_plan.py pins all four.

A round has 10 stops. Each stop follows one start of the job:
    running    the harness waits for both "query started" log lines, then `delay_s`, drawn
               uniformly from [0, 60] s
    start-up   `delay_s`, drawn uniformly from [1, 40] s, counts from the container's start
Signals: KILL (SIGKILL) or TERM (`docker stop`: SIGTERM, up to 60 s to finish).

Rounds (plan section 12):
    1  10 KILL (8 running, 2 start-up) during a realtime run (late events, copies, shuffle)
    2  10 KILL (8 running, 2 start-up) during backfill runs: a bad_first pair run whose valid
       copies go to silver, and 3 smoke-config runs
    3  5 TERM + 5 KILL (8 running, 2 start-up) during a realtime run
    4  only by the coverage rule: 10 KILL, all running, during a rate-limited backfill

Coverage rule, fixed before any round: rounds 1-3 together need >= 5 stops inside a silver
batch, >= 3 inside a bronze batch and >= 4 in start-up. If not, round 4 runs once; its stops
are added and the count is REPORTED either way.

Round 5 (slice 8, D4.8) stops the Kafka broker instead of the job: six times, `BROKER_STOPS`
below draws them.

Round 6 (slice 8b, D4.9) is the final gate's short round (plan section 14): 5 KILL (4 running,
1 start-up) during a realtime run, then 2 `docker restart` of the broker, each while bronze
reads a backlog. e2e/chaos_gate.py runs it.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass
from random import Random
from typing import Any

BASE_SEED = 20261221
STOPS = 10
RUNNING, STARTUP = "running", "start-up"
KILL, TERM = "KILL", "TERM"
RUNNING_DELAY_S = (0.0, 60.0)
STARTUP_DELAY_S = (1.0, 40.0)
REALTIME, PAIR, BACKFILL = "realtime", "pair + smoke runs", "rate-limited backfill"
SWITCH = "realtime, event version 1, then 2"
# The middle of the first silver batch after a restart with data waiting (S6.1: from about 9
# to 27 s after "query started"). Round 2 has four small sends for 10 stops, so each goes
# before the running stops whose drawn delay is nearest to this. The stops do not move.
SILVER_MID_S = 18.0
COVERAGE_NEEDS = {"silver batch": 5, "bronze batch": 3, STARTUP: 4}

CHAOS_CONFIG = "simulator/config.chaos.yaml"
SMOKE_CONFIG = "simulator/config.smoke.yaml"
PAIR_CONFIG = "simulator/config.validcopy.yaml"
BACKFILL_ARGS = ("--pace", "backfill", "--time-scale", "1", "--late-fraction", "0",
                 "--rate", "0.4")
VERSION_1, VERSION_2 = ("--event-schema", "1"), ("--event-schema", "2")
VERSION_2_RULES = 3             # older quality rules refuse version 2 (streaming/gates.py, D5.6)


@dataclass(frozen=True)
class Round:
    number: int
    seed: int
    data: str
    startup_stops: int
    term_stops: int
    stops: int = STOPS

    def data_seed(self, k: int) -> int:
        """The simulator seed of the round's k-th run (1, 2, ...). Fixed by the round's
        seed, so the event ids are too."""
        return self.seed * 100 + k


ROUNDS: dict[int, Round] = {
    1: Round(1, BASE_SEED, REALTIME, startup_stops=2, term_stops=0),
    2: Round(2, BASE_SEED + 1, PAIR, startup_stops=2, term_stops=0),
    3: Round(3, BASE_SEED + 2, REALTIME, startup_stops=2, term_stops=5),
    4: Round(4, BASE_SEED + 3, BACKFILL, startup_stops=0, term_stops=0),
    # 5 and 6 are below; they have programs of their own.
    7: Round(7, BASE_SEED + 6, SWITCH, startup_stops=2, term_stops=0),
}


# --- round 5: broker stops (slice 8, D4.8) --------------------------------------------------

BROKER = "broker stops"
BROKER_ROUND = Round(5, BASE_SEED + 4, BROKER, startup_stops=0, term_stops=0)
RESTART, HARD = "docker restart", "SIGKILL, then docker start"
SENDING, BACKLOG = "while the simulator sends", "while the job reads a backlog"
BROKER_STOPS = 6
# Sending: after the job and the broker both work (again). Three stops with their restarts
# then fit into the 9-minute send.
SENDING_GAP_S = (20.0, 60.0)
# Backlog: after bronze's "query started". Its first batch is done about 5 s later (S6.1).
BACKLOG_DELAY_S = (0.0, 5.0)
HOLD_S = (0.0, 20.0)                # a killed broker stays down this long before its start
OUTAGE_LIMIT_S = 60.0               # below the producer's 120 s delivery timeout


@dataclass(frozen=True)
class BrokerStop:
    i: int              # 1..6
    when: str           # SENDING (1-3) or BACKLOG (4-6)
    how: str            # RESTART or HARD
    delay_s: float
    hold_s: float       # 0 for RESTART

    def to_json(self) -> dict[str, Any]:
        return asdict(self)


def draw_broker(rnd: Round = BROKER_ROUND) -> tuple[BrokerStop, ...]:
    """The broker round's stops, from Random(seed) only: which three are hard kills, then a
    delay and a hold time per stop, in this order."""
    rng = Random(rnd.seed)
    hard = set(rng.sample(range(BROKER_STOPS), BROKER_STOPS // 2))
    out = []
    for k in range(BROKER_STOPS):
        when = SENDING if k < BROKER_STOPS // 2 else BACKLOG
        delay = rng.uniform(*(SENDING_GAP_S if when == SENDING else BACKLOG_DELAY_S))
        hold = rng.uniform(*HOLD_S)
        out.append(BrokerStop(k + 1, when, HARD if k in hard else RESTART, round(delay, 2),
                              round(hold, 2) if k in hard else 0.0))
    return tuple(out)


# --- round 6: the final gate's short round (slice 8b, D4.9) -----------------------------------

GATE = "realtime, then broker restarts"
GATE_ROUND = Round(6, BASE_SEED + 5, GATE, startup_stops=1, term_stops=0, stops=5)
# Nothing is drawn here: round 5's third backlog stop, drawn at 3.82 s, came after the read
# (D4.8). So these are sent as soon as bronze has planned the batch with the backlog.
GATE_BROKER_STOPS = tuple(BrokerStop(i, BACKLOG, RESTART, 0.0, 0.0) for i in (1, 2))


@dataclass(frozen=True)
class Stop:
    i: int              # 1..10 (round 6: 1..5)
    when: str           # RUNNING or STARTUP
    delay_s: float
    signal: str         # KILL or TERM

    def to_json(self) -> dict[str, Any]:
        return asdict(self)


def draw(rnd: Round) -> tuple[Stop, ...]:
    """The round's stops, from Random(seed) only: which are start-up stops, which are
    TERM, then one delay per stop, in this order."""
    rng = Random(rnd.seed)
    startup = set(rng.sample(range(rnd.stops), rnd.startup_stops))
    term = set(rng.sample(range(rnd.stops), rnd.term_stops))
    out = []
    for k in range(rnd.stops):
        lo, hi = STARTUP_DELAY_S if k in startup else RUNNING_DELAY_S
        out.append(Stop(k + 1, STARTUP if k in startup else RUNNING,
                        round(rng.uniform(lo, hi), 2), TERM if k in term else KILL))
    return tuple(out)


@dataclass(frozen=True)
class Slots:
    """Round 2: before which start (its stop's number) each send happens, the job down."""

    pair: int                 # the bad_first run's valid copies (its second phase)
    smoke: tuple[int, ...]    # the three smoke-config runs, in order


def data_slots(stops: Sequence[Stop]) -> Slots:
    """Each send goes before a running stop whose delay is nearest to SILVER_MID_S: the
    pair among stops 1-5 (nothing else may be sent between its two phases, so it goes
    first), then the smoke runs before three later stops."""
    def far(s: Stop) -> tuple[float, int]:
        return abs(s.delay_s - SILVER_MID_S), s.i

    running = [s for s in stops if s.when == RUNNING]
    pair = min((s for s in running if s.i <= STOPS // 2), key=far).i
    later = sorted((s for s in running if s.i > pair), key=far)[:3]
    return Slots(pair, tuple(sorted(s.i for s in later)))


# --- where a stop landed, and the coverage rule --------------------------------------------

def landed(queries_started: Iterable[str], silver: Mapping[str, Any],
           bronze: Mapping[str, Any]) -> list[str]:
    """Where a stop landed, from the job's log and the checkpoints it left.

    start-up      not both queries had logged "query started"
    silver batch  P > C: offsets/P is written, commits/P is not
    bronze batch  the same for bronze's checkpoint
    idle          none of these
    The two queries run side by side, so a stop can be inside both; it counts for both."""
    if not {"bronze", "silver"} <= set(queries_started):
        return [STARTUP]
    out = []
    if silver["P"] is not None and (silver["C"] is None or silver["P"] > silver["C"]):
        out.append("silver batch")
    if bronze["planned"] is not None and (bronze["committed"] is None
                                          or bronze["planned"] > bronze["committed"]):
        out.append("bronze batch")
    return out or ["idle"]


WRITE_ORDER = ("dlq", "late", "silver", "resolutions")


def last_write(silver: Mapping[str, Any], versions: Mapping[str, int | None],
               cut: Mapping[str, int | None] | None) -> str | None:
    """The last completed write of the silver batch in flight (batch P): none, dlq, late,
    silver, resolutions or control. `cut`: the table versions in batch P - 1's control row;
    a table past its version there was written by batch P (by this attempt or an earlier
    one). None: no batch in flight, or no cut to compare with."""
    if silver["P"] is None or silver["P"] == silver["C"] or cut is None:
        return None
    if silver["T"] == silver["P"]:
        return "control"
    def version(of: Mapping[str, int | None], table: str) -> int:
        v = of.get(table)
        return -1 if v is None else v            # no table yet is below version 0

    done = [t for t in WRITE_ORDER if version(versions, t) > version(cut, t)]
    return done[-1] if done else "none"


def coverage(stops: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """Counts per landing place over the stops of one or more rounds, and whether the
    rule is met."""
    counts = {k: 0 for k in ("silver batch", "bronze batch", STARTUP, "idle")}
    n = 0
    for s in stops:
        n += 1
        for place in s["landed"]:
            counts[place] += 1
    missing = {k: f"{counts[k]} of {need}" for k, need in COVERAGE_NEEDS.items()
               if counts[k] < need}
    return {"stops": n, "counts": counts, "needs": COVERAGE_NEEDS, "missing": missing,
            "met": not missing}
