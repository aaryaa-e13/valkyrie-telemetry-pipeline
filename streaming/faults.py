"""TEST-ONLY fault injection at write boundaries (Phase 2 slice 6, D2.6; Phase 3 slice 5).

Inert unless BOTH are set, and they are set only by docker-compose.faults.yml
(used only by e2e/smoke_faults.py; the default compose file cannot set them):

    VALKYRIE_FAULTS_ENABLED=1                  exactly "1"
    VALKYRIE_FAULT_POINT=<point>               one of the process's points (below)
    VALKYRIE_FAULT_TAG=<run tag>               names the marker folder (required when active)
    VALKYRIE_FAULT_DIR                          marker root, default /data/faults

Points per process (a point of another process refuses start-up, exit 2, so the
faults file may set the same env on several services):

    silver  after_read, after_dlq, after_late, after_silver, after_resolutions,
            after_control                                                    (hit)
    replay  replay_after_start, replay_after_data, replay_after_resolutions  (step_hook)
    gold    gold_after_first_table, gold_after_tables                        (step_hook)

The environment is read ONCE, by configure() at start-up (streaming/pipeline.py,
streaming/replay.py, streaming/gold.py). When inactive, hit() is one comparison of a
module global and step_hook() returns None: no environment read, no file I/O, no
marker folder (condition K4).

Silver: the first batch with late AND on-time rows that reaches the point fires
(`after_dlq` also needs at least one DLQ row in the batch; `after_resolutions`, Phase 4
slice 5b, at least one valid-copy resolution written by this attempt). Replay and gold: the step
that maps to the point fires (STEP_POINTS: the job's `after_step` names). Firing
writes the marker `<root>/<tag>/<point>.reached` (JSON, fsync'd), logs
`FAULT REACHED`, and holds still. e2e/smoke_faults.py sees the marker and SIGKILLs the
whole container from outside (`docker kill --signal KILL`): no finally, no atexit, no
JVM shutdown hook. If no kill arrives within HOLD_S, the hook logs `FAULT FALLBACK` and
SIGKILLs the JVM and itself (smoke-faults then reports exit 6).

The marker also makes the hook fire at most once per tag: a replayed batch, a re-run
or a restart with the env still set passes through.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

log = logging.getLogger("streaming.faults")

ENABLED_VAR = "VALKYRIE_FAULTS_ENABLED"
POINT_VAR = "VALKYRIE_FAULT_POINT"
TAG_VAR = "VALKYRIE_FAULT_TAG"
DIR_VAR = "VALKYRIE_FAULT_DIR"
DEFAULT_DIR = "/data/faults"
SILVER_POINTS = ("after_read", "after_dlq", "after_late", "after_silver", "after_resolutions",
                 "after_control")
REPLAY_POINTS = ("replay_after_start", "replay_after_data", "replay_after_resolutions")
GOLD_POINTS = ("gold_after_first_table", "gold_after_tables")
PROCESS_POINTS: dict[str, tuple[str, ...]] = {
    "silver": SILVER_POINTS, "replay": REPLAY_POINTS, "gold": GOLD_POINTS}
POINTS = SILVER_POINTS + REPLAY_POINTS + GOLD_POINTS
# The `after_step` names of streaming.replay.STEPS / streaming.gold.STEPS -> point.
# replay_after_data is after "late": both data writes (silver, then late) are done; the
# late hook runs even when no row goes to late (pinned in tests/spark/test_replay.py).
STEP_POINTS: dict[str, dict[str, str]] = {
    "replay": {"started": "replay_after_start", "late": "replay_after_data",
               "resolutions": "replay_after_resolutions"},
    "gold": {"match_results": "gold_after_first_table",
             "champion_patch_stats": "gold_after_tables"},
}
HOLD_S = 120.0


class FaultSetupError(ValueError):
    """The fault env is clearly meant to be on but is unusable (start-up exits 2)."""


@dataclass(frozen=True)
class FaultConfig:
    point: str
    marker_dir: Path
    hold_s: float = HOLD_S

    @property
    def marker(self) -> Path:
        return self.marker_dir / f"{self.point}.reached"


def load(env: Mapping[str, str], process: str | None = None) -> FaultConfig | None:
    """None (inert) unless ENABLED == "1"; then the point and tag must be valid, and the
    point must belong to `process` (when given)."""
    if env.get(ENABLED_VAR) != "1":
        return None
    point, tag = env.get(POINT_VAR, ""), env.get(TAG_VAR, "")
    allowed = PROCESS_POINTS[process] if process is not None else POINTS
    if point not in allowed:
        raise FaultSetupError(f"{ENABLED_VAR}=1 but {POINT_VAR}={point!r} is not one of "
                              f"{list(allowed)}" + (f" (process {process})" if process else ""))
    if not tag or "/" in tag or tag.startswith("."):
        raise FaultSetupError(f"{ENABLED_VAR}=1 but {TAG_VAR}={tag!r} is not a folder name")
    return FaultConfig(point, Path(env.get(DIR_VAR) or DEFAULT_DIR) / tag)


_active: FaultConfig | None = None


def configure(env: Mapping[str, str] | None = None,
              process: str = "silver") -> FaultConfig | None:
    """Read the fault env once (start-up). Raises FaultSetupError (-> exit 2)."""
    global _active
    if process not in PROCESS_POINTS:
        raise ValueError(f"unknown process {process!r}")
    env = os.environ if env is None else env
    cfg = load(env, process)
    _active = cfg
    if cfg is not None:
        msg = (f"FAULT INJECTION ACTIVE point={cfg.point} markers={cfg.marker_dir} "
               "(TEST ONLY; set by docker-compose.faults.yml)")
        log.warning(msg, extra={"fields": {"point": cfg.point, "process": process,
                                           "marker_dir": str(cfg.marker_dir)}})
        print(f"!!! {msg} !!!", file=sys.stderr, flush=True)
    elif env.get(ENABLED_VAR) is not None or env.get(POINT_VAR) is not None:
        log.warning("fault env partially set; hooks are inert", extra={"fields": {
            ENABLED_VAR: env.get(ENABLED_VAR), POINT_VAR: env.get(POINT_VAR)}})
    return cfg


def hit(point: str, batch_id: int, late_rows: int, ontime_rows: int,
        dlq_rows: int = 0, resolutions: int = 0) -> None:
    """A write boundary of silver batch `batch_id`. No-op unless active for `point`."""
    cfg = _active
    if cfg is None or cfg.point != point:
        return
    if late_rows <= 0 or ontime_rows <= 0:
        return
    if point == "after_dlq" and dlq_rows <= 0:
        return
    if point == "after_resolutions" and resolutions <= 0:
        return
    fire(cfg, batch_id, late_rows, ontime_rows,
         dlq_rows=dlq_rows if point == "after_dlq" else None,
         resolutions=resolutions if point == "after_resolutions" else None)


def fire(cfg: FaultConfig, batch_id: int, late_rows: int, ontime_rows: int,
         killer: Callable[[], None] | None = None, sleep: Callable[[float], None] = time.sleep,
         clock: Callable[[], float] = time.monotonic, dlq_rows: int | None = None,
         resolutions: int | None = None) -> bool:
    """Write the marker and hold the batch until killed. False if it fired before."""
    record: dict[str, Any] = {"point": cfg.point, "batch_id": int(batch_id),
                              "late_rows": int(late_rows), "ontime_rows": int(ontime_rows)}
    if dlq_rows is not None:
        record["dlq_rows"] = int(dlq_rows)
    if resolutions is not None:
        record["resolutions"] = int(resolutions)
    return _fire(cfg, record, f"batch={batch_id}", killer, sleep, clock)


class StepHook:
    """The `after_step` callable for replay or gold (step_hook). `ident` is recorded in
    the marker: the replay id, or the gold run id (gold sets it once it has decided)."""

    def __init__(self, cfg: FaultConfig, process: str, ident: str | int | None = None,
                 killer: Callable[[], None] | None = None,
                 sleep: Callable[[float], None] = time.sleep,
                 clock: Callable[[], float] = time.monotonic) -> None:
        self.cfg, self.process, self.ident = cfg, process, ident
        self._killer, self._sleep, self._clock = killer, sleep, clock

    def __call__(self, step: str) -> None:
        if STEP_POINTS[self.process].get(step) != self.cfg.point:
            return
        record = {"point": self.cfg.point, "process": self.process, "step": step,
                  "id": self.ident}
        _fire(self.cfg, record, f"id={self.ident}", self._killer, self._sleep, self._clock)


def step_hook(process: str, ident: str | int | None = None) -> StepHook | None:
    """The hook for run_replay / run_gold's `after_step`; None when inactive (K4)."""
    cfg = _active
    if cfg is None or cfg.point not in PROCESS_POINTS.get(process, ()):
        return None
    return StepHook(cfg, process, ident)


def _fire(cfg: FaultConfig, record: dict[str, Any], label: str,
          killer: Callable[[], None] | None, sleep: Callable[[float], None],
          clock: Callable[[], float]) -> bool:
    if cfg.marker.exists():
        return False
    cfg.marker_dir.mkdir(parents=True, exist_ok=True)
    record = {**record, "pid": os.getpid(), "at": datetime.now(UTC).isoformat()}
    tmp = cfg.marker.with_suffix(".tmp")
    with tmp.open("w", encoding="utf-8") as fh:
        json.dump(record, fh)
        fh.flush()
        os.fsync(fh.fileno())
    tmp.replace(cfg.marker)
    log.warning(f"FAULT REACHED point={cfg.point} {label}", extra={"fields": record})
    deadline = clock() + cfg.hold_s
    while clock() < deadline:
        sleep(0.05)
    log.error(f"FAULT FALLBACK point={cfg.point} {label}: no external kill within "
              f"{cfg.hold_s:.0f} s; killing the JVM and this process")
    (killer or _kill_jvm_and_self)()
    return True


def _kill_jvm_and_self() -> None:  # pragma: no cover (kills the test runner)
    try:
        from pyspark import SparkContext

        gw = SparkContext._gateway
        if gw is not None and getattr(gw, "proc", None) is not None:
            os.kill(gw.proc.pid, signal.SIGKILL)
    finally:
        os.kill(os.getpid(), signal.SIGKILL)
