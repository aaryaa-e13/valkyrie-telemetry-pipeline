"""Eleven alerts against real faults (Phase 8, slice 8.4, D8.4): make smoke-alerts POINT=JobDown

An alert counts as proven when all of this holds, from saved answers and not from looking at a page:
    1. Quiet before: neither it nor any other alert was active in the 10 minutes before the fault.
    2. The fault is proven by evidence of its own: an exit code, a new start time, refused rows.
    3. It fired after the fault, within its `for` time and 60 s more. Prometheus and the alert log
       (what Alertmanager sent) agree.
    4. It cleared after the repair, within 120 s; the two that look back 10 minutes within 12 min.
       The alert log says "resolved".
    5. Only the expected alerts fired. The companions stand in POINTS, written before the run.
    6. `make verify` passes afterwards: that is a command of its own, after all the points.

An alert that does not fire on its fault is a result (exit 1), no reason to change the fault. One
run is one proof, no rate. The points stop and kill real services: run them alone, on mains power.

Exit 0: proven. 1: not proven. 2: not started, or the fault itself could not be made.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

QUIET_S = 600
GRACE_S = 60.0                # two scrapes, one evaluation, Alertmanager's 5 s, and some room
CLEAR_S = 120.0
LOOKBACK_CLEAR_S = 720.0      # for the two alerts whose window is 10 minutes
OUT = Path("data/e2e")
STATE = Path(os.environ.get("VALKYRIE_STATE") or Path.home() / ".local/state/valkyrie")


class NotStarted(RuntimeError):
    """Not quiet before, or the fault could not be made: this says nothing about the alert."""


def say(text: str) -> None:
    print(f"{datetime.now(UTC):%H:%M:%S} {text}", flush=True)


def sh(*cmd: str, timeout: float = 600, check: bool = True, **env: str) -> str:
    done = subprocess.run(list(cmd), capture_output=True, text=True, timeout=timeout, check=False,
                          env={**os.environ, **env})
    if check and done.returncode != 0:
        raise NotStarted(f"{' '.join(cmd)} ended with {done.returncode}: "
                         f"{(done.stdout + done.stderr).strip()[-400:]}")
    return done.stdout


def make(*args: str, timeout: float = 900) -> str:
    return sh("make", *args, timeout=timeout)


def inspect(container: str) -> dict[str, Any]:
    return dict(json.loads(sh("docker", "inspect", "-f", "{{json .State}}", container)))


# --- what Prometheus and the alert log say -----------------------------------------------------
class Prometheus:
    def __init__(self, url: str = "http://127.0.0.1:9090") -> None:
        self.url = url

    def _get(self, path: str, **args: Any) -> list[dict[str, Any]]:
        url = f"{self.url}/api/v1/{path}?{urllib.parse.urlencode(args)}"
        with urllib.request.urlopen(url, timeout=10) as answer:
            return list(json.load(answer)["data"]["result"])

    def firing(self) -> set[str]:
        return {r["metric"]["alertname"] for r in
                self._get("query", query='ALERTS{alertstate="firing"}')}

    def fired(self, since: float, until: float) -> dict[str, float]:
        """Every alert that fired in between, and when it was first seen."""
        rows = self._get("query_range", query='ALERTS{alertstate="firing"}', start=since,
                         end=until, step=5)
        first: dict[str, float] = {}
        for r in rows:
            name, at = r["metric"]["alertname"], float(r["values"][0][0])
            first[name] = min(at, first.get(name, at))
        return first

    def active_lately(self, seconds: int) -> set[str]:
        """Pending ones too: something was wrong already."""
        return {r["metric"]["alertname"] for r in
                self._get("query", query=f"max_over_time(ALERTS[{seconds}s])")}

    def number(self, question: str) -> float | None:
        rows = self._get("query", query=question)
        return float(rows[0]["value"][1]) if rows else None

    def up_for(self) -> float:
        """Seconds that the exporter has been scraped without a hole, 15 minutes at most."""
        return 15 * float(self.number('sum_over_time(up{job="exporter"}[15m])') or 0)


def logged(file: Path, alert: str, status: str, since: float) -> float | None:
    """When the alert log says so for the first time after `since`."""
    if not file.exists():
        return None
    for line in file.read_text(encoding="utf-8").splitlines():
        entry = json.loads(line)
        at = datetime.fromisoformat(entry["received"].replace("Z", "+00:00")).timestamp()
        if entry["alert"] == alert and entry["status"] == status and at >= since:
            return at
    return None


# --- the points --------------------------------------------------------------------------------
@dataclass
class Point:
    """`fault` makes it and gives its own evidence; `repair` mends it. `waits`: how long the rule
    needs by design from the end of `fault` until it may fire (its number and its `for`)."""

    alert: str
    waits: float
    fault: Callable[[dict[str, Any]], dict[str, Any]]
    repair: Callable[[dict[str, Any]], Any]
    needs: tuple[str, ...] = ()              # what has to run before
    companions: frozenset[str] = frozenset()
    clears: float = CLEAR_S
    notes: dict[str, Any] = field(default_factory=dict)


def killed(container: str) -> dict[str, Any]:
    before = inspect(container)
    sh("docker", "kill", "--signal", "KILL", container)
    after = inspect(container)
    if after["Running"] or after["ExitCode"] != 137:
        raise NotStarted(f"{container} was not killed: {after}")
    return {"container": container, "exit_code": after["ExitCode"], "ran_since":
            before["StartedAt"], "ended": after["FinishedAt"]}


def stopped(container: str) -> dict[str, Any]:
    sh("docker", "stop", container)
    after = inspect(container)
    return {"container": container, "running": after["Running"], "ended": after["FinishedAt"]}


def fresh_seed() -> str:
    return str(time.time_ns() // 1_000_000)


def slow_job(notes: dict[str, Any]) -> dict[str, Any]:
    """The job gets 3 % of one processor, and then there is something to read."""
    sh("docker", "update", "--cpus", "0.03", "valkyrie-spark")
    make("sim-local", f"SEED={fresh_seed()}")
    cpus = sh("docker", "inspect", "-f", "{{.HostConfig.NanoCpus}}", "valkyrie-spark").strip()
    return {"nano_cpus": int(cpus)}


def fast_job(notes: dict[str, Any]) -> None:
    sh("docker", "update", "--cpus", str(os.cpu_count() or 8), "valkyrie-spark")


def rows(outcome: str) -> float:
    return Prometheus().number(f'valkyrie_rows_total{{outcome="{outcome}"}}') or 0


def rows_came(outcome: str, before: float) -> dict[str, Any]:
    end = time.monotonic() + 180
    while (now := rows(outcome)) <= before:
        if time.monotonic() > end:
            raise NotStarted(f"no new {outcome} row arrived in silver")
        time.sleep(3)
    return {f"{outcome}_rows_before": before, f"{outcome}_rows_after": now}


def bad_data(notes: dict[str, Any]) -> dict[str, Any]:
    before = rows("rejected")
    sh(".venv/bin/python", "-m", "simulator.main", "--config", "simulator/config.bad.yaml",
       "--seed", fresh_seed())
    return rows_came("rejected", before)


def simulated(matches: int, *more: str) -> int:
    """A small run, sent as fast as it goes. How many messages Kafka has confirmed."""
    done = subprocess.run([".venv/bin/python", "-m", "simulator.main", "--config",
                           "simulator/config.soak.yaml", "--seed", fresh_seed(), "--matches",
                           str(matches), *more], capture_output=True, text=True, timeout=300,
                          check=False)
    for line in (done.stdout + done.stderr).splitlines():
        if '"run complete"' in line and done.returncode == 0:
            return int(json.loads(line)["delivered"])
    raise NotStarted(f"the simulator ended with {done.returncode}: {done.stderr[-300:]}")


GOOD_CLOCK_MATCHES, SLOW_CLOCK_MATCHES, SLOW_BY_S = 6, 8, 900


def late_data(notes: dict[str, Any]) -> dict[str, Any]:
    """First some messages with the right time, so that the watermark is at now. Then a sender whose
    clock is 15 minutes slow: every event of his is late. At least 38 % of the rows, by the plan;
    the rule asks for 10. The first fault had made 3 % (D8.4)."""
    on_time, late = rows("on_time"), rows("late")
    good = simulated(GOOD_CLOCK_MATCHES)
    came = rows_came("on_time", on_time + good - 1)           # all of them, before the late ones
    slow = simulated(SLOW_CLOCK_MATCHES, "--start-time",
                     datetime.fromtimestamp(time.time() - SLOW_BY_S, UTC).isoformat())
    return {"sent_on_time": good, "sent_late": slow, **came, **rows_came("late", late + slow - 1)}


def dead_replay(notes: dict[str, Any]) -> dict[str, Any]:
    """SIGKILL for the wrapper and its container as soon as the wrapper holds the lease."""
    lease = Path("data/lake/_control/writer.lease")
    notes["replay"] = f"rp-alert-{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    make("spark-stop")
    replay = subprocess.Popen([".venv/bin/python", "-m", "e2e.replay_run", "--replay-id",
                               notes["replay"], "--rules-version", "2", "--reasons", "bad_enum"],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    end = time.monotonic() + 120
    while not lease.exists():
        if replay.poll() is not None or time.monotonic() > end:
            raise NotStarted(f"the replay took no lease (exit {replay.poll()})")
        time.sleep(0.02)
    replay.kill()
    replay.wait()
    for name in sh("docker", "ps", "-q", "--filter",
                   "label=com.docker.compose.service=spark-batch").split():
        sh("docker", "kill", "--signal", "KILL", name, check=False)
    held = json.loads(lease.read_text(encoding="utf-8"))
    if held["pid"] != replay.pid or held["holder"] != notes["replay"]:
        raise NotStarted(f"the lease is not that replay's: {held}")
    return {"wrapper_exit": replay.returncode, "lease": held["holder"], "since": held["started_at"]}


def replay_again(notes: dict[str, Any]) -> None:
    make("replay", f"REPLAY_ID={notes['replay']}", "RULES_VERSION=2", "REASONS=bad_enum")


def new_scratch_topic(notes: dict[str, Any]) -> dict[str, Any]:
    """The scratch topic and lake of smoke-recreate, watched by a second exporter: first the job
    reads the topic, then the topic is deleted and made again."""
    from e2e import smoke_recreate as sr
    ops = sr.Ops("game-events", f"alert-{datetime.now(UTC):%Y%m%dT%H%M%SZ}")
    ops.preflight()
    old = sr.new_topic(ops)
    ends = sr.ends(ops.send("R1"))
    read, silver = sr.has_read(ops, "base", ends), ops.folder("base") / "status" / "silver.json"
    sr.one_start(ops, "base", lambda lines: read(lines) and silver.exists())
    folder = f"/data/{sr.SCRATCH.as_posix()}/{ops.stamp}/base"
    sh("docker", "compose", "--profile", "monitoring", "run", "-d", "--no-deps", "--name",
       "valkyrie-exporter-scratch", "-e", f"TOPIC_NAME={sr.SCRATCH_TOPIC}", "-e",
       f"VALKYRIE_DATA={folder}", "exporter")
    targets(["valkyrie-exporter-scratch:9108"])
    mine = 'valkyrie_topic_id_match{job="scratch"}'
    end = time.monotonic() + 120
    while Prometheus().number(mine) != 1:
        if time.monotonic() > end:
            raise NotStarted("the second exporter never said that the topic is the same")
        time.sleep(3)
    return {"old_id": old, "new_id": sr.new_topic(ops), "match_before": 1}


def scratch_exporter_off(notes: dict[str, Any]) -> None:
    targets([])
    sh("docker", "stop", "valkyrie-exporter-scratch")
    sh("docker", "rm", "valkyrie-exporter-scratch")


def targets(hosts: list[str]) -> None:
    """Prometheus reads this folder by itself (job `scratch` in prometheus.yml)."""
    file = STATE / "monitoring" / "targets" / "scratch.json"
    file.write_text(json.dumps([{"targets": hosts}] if hosts else []), encoding="utf-8")


def answer(step: str, output: str) -> dict[str, Any]:
    """What a warehouse step said about itself: its line `LOAD {...}`, `COMPARE {...}`."""
    for line in output.splitlines():
        if line.startswith(f"{step.upper()} {{"):
            return dict(json.loads(line.split(" ", 1)[1]))
    raise NotStarted(f"no answer of the step {step}: {output.strip()[-300:]}")


def wrong_row(notes: dict[str, Any]) -> dict[str, Any]:
    """One row of the marts is changed between build and compare, so the build is not released.
    Only "failed, with differences" proves that. A refused compare would be red too, and mean
    nothing: the first version forgot the load's number and would have believed it (D8.4)."""
    import psycopg

    from warehouse.config import WarehouseConfig
    number = f"LOAD_ID={answer('load', make('warehouse-load'))['load_id']}"
    make("warehouse-build", number)
    with psycopg.connect(**WarehouseConfig.load().connect_args(), autocommit=True) as conn:
        changed = conn.execute(
            "update marts.champion_patch_stats set wins = wins + 1 where ctid = "
            "(select min(ctid) from marts.champion_patch_stats)").rowcount
        said = answer("compare", sh("make", "warehouse-compare", number, check=False))
        status = conn.execute("select build_id, released from ops.status").fetchone()
    if (changed != 1 or said["status"] != "failed" or not said.get("differences")
            or not status or status[1]):
        raise NotStarted(f"the wrong row was not found: {changed} changed, {status}, {said}")
    return {"rows_changed": changed, "build": status[0], "released": status[1],
            "compare_says": said["why"], "differences": said["differences"]}


def dead_airflow(notes: dict[str, Any]) -> dict[str, Any]:
    """The power goes off, as in P11: all of it at once, and systemd does not start it again."""
    from airflow import service
    group = Path("/sys/fs/cgroup") / service.systemctl("show", service.SLICE, "-P",
                                                       "ControlGroup").strip().lstrip("/")
    before = (group / "cgroup.events").read_text()
    (group / "cgroup.kill").write_text("1")
    for name in service.SERVICES:
        service.systemctl("stop", service.unit(name), check=False)
    left = [n for n in service.SERVICES
            if service.systemctl("is-active", service.unit(n), check=False) == "active"]
    if "populated 1" not in before or left:
        raise NotStarted(f"Airflow was not at work, or still is: {before} {left}")
    return {"killed_group": service.SLICE, "still_active": left}


POINTS = {p.alert: p for p in (
    Point("MonitoringBlind", 60, lambda n: stopped("valkyrie-exporter"),
          lambda n: sh("docker", "start", "valkyrie-exporter")),
    Point("PostgresDown", 60, lambda n: killed("valkyrie-postgres"),
          lambda n: make("warehouse-up"), ("postgres",)),
    Point("AirflowDown", 120, dead_airflow, lambda n: make("airflow-up"), ("postgres", "airflow")),
    Point("NotReleased", 1800, wrong_row, lambda n: make("warehouse"), ("postgres",)),
    Point("JobDown", 60, lambda n: killed("valkyrie-spark"), lambda n: make("spark-up"), ("job",)),
    # Without its broker the job ends with exit 1 after about a minute (D4.8). JobDown and the
    # second repair were added after the first run, which had missed both (D8.4).
    Point("KafkaDown", 60, lambda n: stopped("valkyrie-kafka"),
          lambda n: (make("up"), make("spark-up")), ("job",),
          frozenset({"DataNotFresh", "JobDown"})),
    Point("DataNotFresh", 180, slow_job, fast_job, ("job",)),
    Point("DeadLetters", 0, bad_data, lambda n: None, ("job",), frozenset({"ManyLateEvents"}),
          LOOKBACK_CLEAR_S),
    Point("ManyLateEvents", 0, late_data, lambda n: None, ("job",), clears=LOOKBACK_CLEAR_S),
    Point("StaleLease", 600, dead_replay, replay_again),
    Point("TopicRecreated", 0, new_scratch_topic, scratch_exporter_off),
)}


# --- one point, start to end ---------------------------------------------------------------------
def problems(r: Mapping[str, Any], point: Point) -> list[str]:
    """What is missing for "proven". Empty: nothing."""
    out = []
    if r["fired_after_s"] is None:
        out.append(f"{point.alert} did not fire within {point.waits + GRACE_S:.0f} s")
    elif r["logged_after_s"] is None:
        out.append(f"{point.alert} fired in Prometheus, but it is not in the alert log")
    if r["fired_after_s"] is not None and r["cleared_after_s"] is None:
        out.append(f"{point.alert} did not clear within {point.clears:.0f} s after the repair")
    elif r["fired_after_s"] is not None and r["resolved_after_s"] is None:
        out.append('the alert log has no "resolved"')
    others = set(r["all_that_fired"]) - {point.alert} - point.companions
    if others:
        out.append(f"alerts that nobody expected: {sorted(others)}")
    return out


def until(what: Callable[[], Any], limit: float, clock: Any = time) -> Any:
    end = clock.time() + limit
    while not (found := what()):
        if clock.time() > end:
            return None
        clock.sleep(2)
    return found


def play(point: Point, prom: Any, log: Path, clock: Any = time) -> dict[str, Any]:
    if prom.up_for() < QUIET_S:
        raise NotStarted(f"the monitoring runs for less than {QUIET_S} s: nobody knows if it was "
                         "quiet before")
    for what in point.needs:
        if not prom.number(f'valkyrie_up{{what="{what}"}}'):
            raise NotStarted(f"{what} has to run before this point")
    if active := prom.active_lately(QUIET_S):
        raise NotStarted(f"not quiet before: {sorted(active)}")
    begun = clock.time()
    say(f"{point.alert}: the fault")
    try:
        evidence = point.fault(point.notes)
    except Exception as exc:                 # whatever it was, the alert was not tried: exit 2
        with contextlib.suppress(Exception):
            point.repair(point.notes)        # the fault may be there by half
        raise NotStarted(f"the fault could not be made: {type(exc).__name__}: {exc}") from exc
    made = clock.time()
    say(f"  evidence {json.dumps(evidence)}")
    r: dict[str, Any] = dict.fromkeys(("fired_after_s", "logged_after_s", "cleared_after_s",
                                       "resolved_after_s"))
    try:
        fired = until(lambda: prom.fired(begun, clock.time()).get(point.alert),
                      point.waits + GRACE_S, clock)
        if fired:
            r["fired_after_s"] = round(fired - made, 1)
            at = until(lambda: logged(log, point.alert, "firing", begun), 30, clock)
            r["logged_after_s"] = at and round(at - made, 1)
        say(f"  fired after {r['fired_after_s']} s, in the log after {r['logged_after_s']} s")
    finally:
        started = clock.time()
        point.repair(point.notes)
        mended = clock.time()
    say(f"  repaired in {mended - started:.0f} s")
    if fired:
        since = made if point.clears == LOOKBACK_CLEAR_S else mended
        if until(lambda: point.alert not in prom.firing(), point.clears, clock):
            r["cleared_after_s"] = round(clock.time() - since, 1)
            at = until(lambda: logged(log, point.alert, "resolved", made), 45, clock)
            r["resolved_after_s"] = at and round(at - since, 1)
    r.update(alert=point.alert, evidence=evidence, begun=datetime.fromtimestamp(begun, UTC)
             .isoformat(timespec="seconds"), repair_took_s=round(mended - started, 1),
             all_that_fired=sorted(prom.fired(begun, clock.time())),
             companions=sorted(point.companions), waits_by_design_s=point.waits)
    r["problems"] = problems(r, point)
    r["result"] = "NOT PROVEN" if r["problems"] else "PROVEN"
    return r


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Prove an alert on a real fault")
    p.add_argument("--point", choices=sorted(POINTS), required=True)
    a = p.parse_args(argv)
    try:
        r = play(POINTS[a.point], Prometheus(), STATE / "monitoring" / "alerts" / "alerts.jsonl")
    except (NotStarted, OSError, subprocess.TimeoutExpired) as exc:
        print(f"smoke-alerts: {a.point}: not started: {exc}", file=sys.stderr)
        return 2
    OUT.mkdir(parents=True, exist_ok=True)
    file = OUT / f"smoke_alerts_{a.point}_{datetime.now(UTC):%Y%m%dT%H%M%SZ}.json"
    file.write_text(json.dumps(r, indent=1) + "\n", encoding="utf-8")
    print("SUMMARY " + json.dumps(r))
    return 0 if r["result"] == "PROVEN" else 1


if __name__ == "__main__":
    with contextlib.suppress(KeyboardInterrupt):
        raise SystemExit(main())
    raise SystemExit(130)
