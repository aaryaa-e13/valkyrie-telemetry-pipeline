"""How make smoke-alerts judges (Phase 8, slice 8.4). No Docker: a planted Prometheus and clock."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml

from e2e import smoke_alerts as sa
from simulator.config import load_config
from simulator.main import prepare_run

ROOT = Path(__file__).resolve().parents[2]
START = 1_800_000_000.0


class World:
    """An alert that fires `fires` s after the fault and clears `clears` s after the repair."""

    def __init__(self, log: Path, fires: float | None = 70, clears: float | None = 30,
                 also: dict[str, float] | None = None, writes: tuple[str, ...] = ("firing",
                                                                                 "resolved")
                 ) -> None:
        self.t, self.log, self.fires, self.clears = START, log, fires, clears
        self.also, self.writes, self.said = also or {}, writes, set[str]()
        self.fault_at = self.repair_at = float("inf")
        self.up, self.lately, self.runs = 900.0, set[str](), 1.0

    def time(self) -> float:
        return self.t

    def sleep(self, seconds: float) -> None:
        self.t += seconds
        for status, on in (("firing", self.on()), ("resolved", self.off())):
            if on and status in self.writes and status not in self.said:
                self.said.add(status)
                with self.log.open("a") as f:
                    at = datetime.fromtimestamp(self.t, UTC).isoformat()
                    f.write(json.dumps({"alert": "A", "status": status, "received": at}) + "\n")

    def on(self) -> bool:
        return self.fires is not None and self.t >= self.fault_at + self.fires and not self.off()

    def off(self) -> bool:
        return self.clears is not None and self.t >= self.repair_at + self.clears

    def fault(self, notes: dict[str, Any]) -> dict[str, Any]:
        self.fault_at = self.t
        return {"exit_code": 137}

    def repair(self, notes: dict[str, Any]) -> None:
        self.repair_at = self.t

    def up_for(self) -> float:
        return self.up

    def number(self, question: str) -> float | None:
        return self.runs

    def active_lately(self, seconds: int) -> set[str]:
        return self.lately

    def firing(self) -> set[str]:
        return {"A"} if self.on() else set()

    def fired(self, since: float, until: float) -> dict[str, float]:
        out = {n: self.fault_at + s for n, s in self.also.items() if self.t >= self.fault_at + s}
        if self.fires is not None and self.t >= self.fault_at + self.fires:
            out["A"] = self.fault_at + self.fires
        return out


def run(world: World, **more: Any) -> dict[str, Any]:
    point = sa.Point("A", 60, world.fault, world.repair, **more)
    return sa.play(point, world, world.log, world)


def test_a_fault_that_breaks_is_no_answer_about_the_alert(tmp_path):
    """Not "not proven": the alert was never tried. What was done by half is repaired."""
    world, mended = World(tmp_path / "log"), []
    point = sa.Point("A", 60, lambda notes: 1 / 0, mended.append)
    with pytest.raises(sa.NotStarted, match="could not be made: ZeroDivisionError"):
        sa.play(point, world, world.log, world)
    assert mended == [{}]


def test_proven(tmp_path):
    r = run(World(tmp_path / "log"))
    assert r["result"] == "PROVEN" and r["problems"] == []
    assert r["fired_after_s"] == 70 and 70 <= r["logged_after_s"] <= 75
    assert 30 <= r["cleared_after_s"] <= 33 and r["all_that_fired"] == ["A"]


@pytest.mark.parametrize(("world", "why"), [
    ({"fires": None}, "did not fire"), ({"fires": 125}, "did not fire"),
    ({"writes": ("resolved",)}, "not in the alert log"),
    ({"clears": None}, "did not clear"), ({"clears": 125}, "did not clear"),
    ({"writes": ("firing",)}, 'no "resolved"'),
    ({"also": {"B": 20}}, "nobody expected: ['B']")])
def test_not_proven(tmp_path, world, why):
    w = World(tmp_path / "log", **world)
    r = run(w)
    assert r["result"] == "NOT PROVEN" and why in "; ".join(r["problems"])
    assert w.repair_at < float("inf")                      # mended all the same


def test_a_companion_is_allowed(tmp_path):
    r = run(World(tmp_path / "log", also={"B": 20}), companions=frozenset({"B"}))
    assert r["result"] == "PROVEN" and r["all_that_fired"] == ["A", "B"]


@pytest.mark.parametrize(("what", "value", "why"), [
    ("up", 599, "less than 600 s"), ("lately", {"B"}, "not quiet before"),
    ("runs", 0, "job has to run")])
def test_not_started(tmp_path, what, value, why):
    w = World(tmp_path / "log")
    setattr(w, what, value)
    with pytest.raises(sa.NotStarted, match=why):
        run(w, needs=("job",))
    assert w.fault_at == float("inf")                      # nothing was broken


def test_an_entry_from_before_the_fault_does_not_count(tmp_path):
    log = tmp_path / "log"
    log.write_text(json.dumps({"alert": "A", "status": "firing",
                               "received": "2020-01-01T00:00:00Z"}) + "\n")
    assert sa.logged(log, "A", "firing", START) is None
    assert sa.logged(tmp_path / "none", "A", "firing", START) is None


def test_every_alert_has_a_point_or_is_named_as_not_proven():
    rules = yaml.safe_load((ROOT / "monitoring/prometheus/rules.yml").read_text())["groups"]
    alerts = {r["alert"]: r.get("for", "0s") for g in rules for r in g["rules"] if "alert" in r}
    assert set(alerts) - set(sa.POINTS) == {"JobMemoryHigh", "DiskLow"}
    assert set(sa.POINTS) < set(alerts) and len(sa.POINTS) == 11
    for name, p in sa.POINTS.items():                      # the wait is at least the rule's `for`
        assert p.waits >= float(alerts[name].removesuffix("s")), name
        assert p.companions < set(alerts)


def test_the_late_fault_clears_its_rule_by_far_on_paper():
    """ManyLateEvents asks for 10 %. For 300 seeds: the plan as the simulator makes it."""
    now, shares, most = datetime(2026, 12, 25, 12, tzinfo=UTC), [], 0
    for seed in range(300):
        plans = []
        for matches, start in ((sa.GOOD_CLOCK_MATCHES, None),
                               (sa.SLOW_CLOCK_MATCHES, now - timedelta(seconds=sa.SLOW_BY_S))):
            cfg = load_config(ROOT / "simulator/config.soak.yaml", overrides={
                "seed": seed, "num_matches": matches,
                "start_time": start and start.isoformat()}, env={})
            plans.append([p.event.event_time for p in prepare_run(cfg, now=now)[1]])
        good, slow = plans
        assert max(slow) < max(good) - timedelta(seconds=60 + 300)      # the watermark, and room
        shares.append(len(slow) / (len(good) + len(slow)))
        most = max(most, len(good) + len(slow))
    assert min(shares) > 0.38 and most <= 200


# --- NotReleased: the wrong row has to be found, not only something red
class Warehouse:
    """Stands in for `make warehouse-*` and for Postgres. Like the real one it refuses a later
    step without the load's number."""

    def __init__(self, compare: dict[str, Any], released: bool = False) -> None:
        self.compare, self.released, self.calls = compare, released, list[tuple[str, ...]]()

    def sh(self, *cmd: str, check: bool = True, timeout: float = 0) -> str:
        self.calls.append(cmd)
        step = cmd[1].removeprefix("warehouse-")
        said = {"load": {"status": "up_to_date", "load_id": 12}, "build": {"status": "built"},
                "compare": self.compare}[step]
        if step != "load" and "LOAD_ID=12" not in cmd:
            said = {"status": "refused", "why": "needs the load id"}
        if check and said["status"] in ("refused", "failed"):
            raise sa.NotStarted(f"{cmd} ended with 2")
        return f"Postgres accepts the password\n{step.upper()} {json.dumps(said)}\n"

    def connect(self, **kwargs: Any) -> Warehouse:
        return self

    def __enter__(self) -> Warehouse:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, sql: str) -> Warehouse:
        return self

    rowcount = 1

    def fetchone(self) -> tuple[int, bool]:
        return 18, self.released


FOUND = {"status": "failed", "why": "the marts differ from gold", "differences": 1}


def play_wrong_row(monkeypatch: pytest.MonkeyPatch, world: Warehouse) -> dict[str, Any]:
    import psycopg

    from warehouse.config import WarehouseConfig
    monkeypatch.setattr(sa, "sh", world.sh)
    monkeypatch.setattr(psycopg, "connect", world.connect)
    monkeypatch.setattr(WarehouseConfig, "load", classmethod(lambda cls: cls()))
    monkeypatch.setattr(WarehouseConfig, "connect_args", lambda self: {})
    return sa.wrong_row({})


def test_the_wrong_row_is_made_with_the_loads_number(monkeypatch):
    world = Warehouse(FOUND)
    found = play_wrong_row(monkeypatch, world)
    assert (found["build"], found["released"], found["differences"]) == (18, False, 1)
    assert [c[1:] for c in world.calls] == [
        ("warehouse-load",), ("warehouse-build", "LOAD_ID=12"), ("warehouse-compare", "LOAD_ID=12")]


@pytest.mark.parametrize("world", [
    Warehouse({"status": "refused", "why": "needs the load id"}),
    Warehouse({"status": "failed", "why": "no connection"}),
    Warehouse({"status": "equal", "differences": 0}),
    Warehouse(FOUND, released=True)], ids=["refused", "failed for another reason", "equal",
                                           "released"])
def test_another_red_compare_proves_nothing(monkeypatch, world):
    with pytest.raises(sa.NotStarted, match="the wrong row was not found"):
        play_wrong_row(monkeypatch, world)
