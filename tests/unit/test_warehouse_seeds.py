"""The warehouse's invented seeds fit the simulator's catalog (Phase 6, D6.3)."""

from __future__ import annotations

import csv
from datetime import datetime

from simulator.catalog import CHAMPIONS
from simulator.config import SimulatorConfig
from warehouse.dbt_run import PROJECT


def seed(name: str) -> list[dict[str, str]]:
    with (PROJECT / "seeds" / f"{name}.csv").open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def changed_in(patch: str) -> set[str]:
    return {c["champion_id"] for c in seed("champion_changes") if c["patch_version"] == patch}


def test_every_champion_starts_on_the_first_patch_and_two_change_in_both_later_ones() -> None:
    assert changed_in("14.2") == set(CHAMPIONS)
    assert (len(changed_in("14.3")), len(changed_in("14.4"))) == (6, 6)
    assert changed_in("14.3") & changed_in("14.4") == {"ch_nyxara", "ch_quillon"}
    assert changed_in("14.3") | changed_in("14.4") <= set(CHAMPIONS)


def test_no_change_is_there_twice_and_each_one_changes_something() -> None:
    changes = seed("champion_changes")
    assert len({(c["champion_id"], c["patch_version"]) for c in changes}) == len(changes) == 32
    now: dict[str, tuple[str, str]] = {}
    for c in sorted(changes, key=lambda c: c["patch_version"]):
        assert (c["role"], c["power"]) != now.get(c["champion_id"]), c
        now[c["champion_id"]] = (c["role"], c["power"])


def test_the_patches_come_out_in_order_and_the_simulators_default_is_one_of_them() -> None:
    patches = {p["patch_version"]: datetime.fromisoformat(p["released_at"])
               for p in seed("patches")}
    assert list(patches) == ["14.2", "14.3", "14.4"]
    assert list(patches.values()) == sorted(set(patches.values()))
    assert all(released.tzinfo for released in patches.values())
    assert SimulatorConfig().patch_version in patches
    assert {c["patch_version"] for c in seed("champion_changes")} == set(patches)
