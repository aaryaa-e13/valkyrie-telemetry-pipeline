"""2,000 random matches in three loads: the marts against two references in Python (D6.6b).

The fixture lake has 23 matches, chosen by hand. The mentor's review broke 39 rules of the SQL one
at a time, and the tests saw only 29. Here the odd cases come in every mixture.

    matches and champion stats   streaming/oracle_gold.py, which verify uses against Spark's gold
    players                      random_matches.players, written from D6.2's text
    patch and champion keys      `champion_keys` below, written from D6.3's text"""

from __future__ import annotations

import csv
import json
from collections import Counter
from collections.abc import Callable, Iterator
from pathlib import Path

import psycopg
import pytest

from streaming.oracle_gold import MATCH_COLUMNS, STAT_COLUMNS, compute
from tests.warehouse.builds import SEEDS, build, snapshot
from tests.warehouse.checks import table_problems
from tests.warehouse.conftest import scratch_database
from tests.warehouse.random_matches import (
    LOADS,
    SENTINEL,
    Row,
    load_rows,
    players,
    random_rows,
)
from warehouse.loader.load import prepare_database

REST = ("n_kills", "n_purchases", "gold_spent", "kills_without_player", "deaths_without_player",
        "purchases_without_player", "gold_without_player")


ALARM = "facts_have_their_dimension_rows"


def alarms(output: Path) -> int:
    """How many rows that dbt test found."""
    results = json.loads((output / "target" / "run_results.json").read_text(encoding="utf-8"))
    [n] = [r["failures"] for r in results["results"] if r["unique_id"].split(".")[2] == ALARM]
    return int(n)


def champion_keys() -> dict[tuple[str, str], str]:
    """(champion, patch) -> the version that was valid on that patch: its newest change so far."""
    with (SEEDS / "patches.csv").open(encoding="utf-8") as f:
        patches = [p["patch_version"] for p in sorted(csv.DictReader(f),
                                                      key=lambda p: p["released_at"])]
    with (SEEDS / "champion_changes.csv").open(encoding="utf-8") as f:
        changes = {(c["champion_id"], c["patch_version"]) for c in csv.DictReader(f)}
    out: dict[tuple[str, str], str] = {}
    for champion in {c for c, _ in changes}:
        valid = None
        for patch in patches:
            valid = f"{champion}@{patch}" if (champion, patch) in changes else valid
            if valid:
                out[champion, patch] = valid
    return out


KEYS = champion_keys()
PATCHES = {patch for _, patch in KEYS}


@pytest.fixture(scope="module")
def events() -> list[Row]:
    return random_rows()


@pytest.fixture(scope="module")
def after(events: list[Row], tmp_path_factory: pytest.TempPathFactory
          ) -> Iterator[dict[int, dict[str, list[Row]]]]:
    """load id -> the marts after that load's build. The first build is full, the others are
    incremental. dbt's own tests must pass each time, but for one that is right to fail: it finds
    the picks without a player id. The quality gates let none through, so in the live lake such a
    pick is a fault. Here it must find exactly them."""
    tmp = tmp_path_factory.mktemp("random")
    out = {}
    with scratch_database() as db, psycopg.connect(**db, autocommit=True) as conn:
        prepare_database(conn)
        for load in range(1, LOADS + 1):
            load_rows(conn, load, [e for e in events if e["load_id"] == load])
            no_id = [e for e in events if e["load_id"] <= load and e["player_id"] is None
                     and e["event_type"] == "champion_pick" and e["match_id"]]
            assert build(db, tmp / "dbt") == {ALARM: "fail"}
            assert alarms(tmp / "dbt") == len(no_id) > 0
            out[load] = snapshot(db)
        yield out


@pytest.mark.parametrize("load", range(1, LOADS + 1))
def test_the_marts_equal_the_references(load: int, events: list[Row],
                                        after: dict[int, dict[str, list[Row]]]) -> None:
    seen, got = [e for e in events if e["load_id"] <= load], after[load]
    gold = compute(seen)
    picks, people, rest = players(seen, gold.matches)
    newest: dict[str, int] = {}
    for e in seen:
        newest[e["match_id"]] = max(newest.get(e["match_id"], 0), e["load_id"])
    matches = [{**{c: m[c] for c in MATCH_COLUMNS}, **rest[m["match_id"]],
                "patch_key": m["patch_version"] if m["patch_version"] in PATCHES else "unknown",
                "built_load_id": newest[m["match_id"]]} for m in gold.matches]
    for p in picks:
        p.update(champion_key=KEYS.get((p["champion_id"], p["patch_version"]), "unknown"),
                 patch_key=p["patch_version"] if p["patch_version"] in PATCHES else "unknown",
                 built_load_id=newest[p["match_id"]])
    stats = [{c: s[c] for c in STAT_COLUMNS} for s in gold.stats]
    for table, want, key in (("fct_match", matches, ("match_id",)),
                             ("champion_patch_stats", stats, ("champion_id", "patch_version")),
                             ("fct_player_match", picks, ("pick_event_id",)),
                             ("dim_player", people, ("player_id",))):
        assert set(want[0]) == set(got[table][0]), table           # no column is left out
        problems = table_problems(table, want, got[table], key)
        assert problems == [], (len(problems), problems[:5])


# --- the cases that must be in the data -------------------------------------------------------
def of(kind: str, rows: list[Row]) -> list[Row]:
    return [r for r in rows if r["event_type"] == kind]


def sequence(rows: list[Row]) -> list[int]:
    return [r["match_seq"] for r in rows if r["match_seq"] is not None]


CASES: dict[str, Callable[[list[Row], Counter[str]], bool]] = {
    "two regions": lambda m, _: len({r["region"] for r in m} - {None}) == 2,
    "two starts": lambda m, _: len(of("match_start", m)) == 2,
    "only the start is missing": lambda m, _: not of("match_start", m) and (
        len(of("match_end", m)) == 1 and Counter(p["team"] for p in of("champion_pick", m))
        ["blue"] == len(of("champion_pick", m)) / 2 > 0),
    "a match_seq is missing, the others have no gap": lambda m, _: (
        len(sequence(m)) < len(m) and set(sequence(m)) == set(range(1, len(m)))),
    "a match_seq is doubled, the highest is right": lambda m, _: (
        max(sequence(m), default=0) == len(m) == len(sequence(m)) > len(set(sequence(m)))),
    "no picks, but a start and an end": lambda m, _: (
        not of("champion_pick", m) and len(of("match_start", m)) == len(of("match_end", m)) == 1),
    "one end, and it names no winner": lambda m, _: (
        [e["winning_team"] for e in of("match_end", m)] == [None]),
    "a player killed more often than he died": lambda m, _: any(
        k["player_id"] != k["victim_id"] for k in of("kill", m)),
    "one pick without a player id": lambda m, _: (
        [p["player_id"] for p in of("champion_pick", m)].count(None) == 1),
    "a placeholder id": lambda m, _: any(
        SENTINEL in (p["quality_flags"] or []) for p in of("champion_pick", m)),
    "a player with one match ever": lambda m, played: any(
        played[p["player_id"]] == 1 for p in of("champion_pick", m)),
    "a player with several matches": lambda m, played: any(
        played[p["player_id"]] > 1 for p in of("champion_pick", m)),
    "a known player's purchase without a price": lambda m, _: any(
        b["gold"] is None and [p["player_id"] for p in of("champion_pick", m) if SENTINEL not in (
            p["quality_flags"] or [])].count(b["player_id"]) == 1
        for b in of("item_purchase", m)),
    "a purchase without a price that no player row holds": lambda m, _: any(
        b["gold"] is None and b["player_id"] not in [p["player_id"] for p in of(
            "champion_pick", m)] for b in of("item_purchase", m)),
    "events in two loads": lambda m, _: len({r["load_id"] for r in m}) > 1}


def test_the_data_holds_every_case(events: list[Row]) -> None:
    by_match: dict[str, list[Row]] = {}
    for e in events:
        if e["match_id"]:
            by_match.setdefault(e["match_id"], []).append(e)
    played = Counter(p["player_id"] for p in of("champion_pick", events) if p["player_id"])
    found = {name: sum(case(m, played) for m in by_match.values()) for name, case in CASES.items()}
    print("CASES", found)
    assert len(by_match) == 2_000 and min(found.values()) >= 10, found
