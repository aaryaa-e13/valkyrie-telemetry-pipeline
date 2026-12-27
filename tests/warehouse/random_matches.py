"""Random matches for test_random_matches.py, and the players' reference (Phase 6, D6.6b).

The matches are wrong on purpose: a start, an end or picks missing or there twice, several patches
or regions, gaps and doubles in match_seq, ids missing, late and replayed events. Missing ids and
numbers can only be in rows from before the quality gates (Phase 3), but the SQL has rules for
them, so they are here. Each oddity comes often enough, alone and with others, that a broken rule
shows. The seed is fixed, so every run has the same rows.

`players(rows, matches)` is written from the text of D6.2 and D6.3, not from the SQL: plain loops,
one match at a time."""

from __future__ import annotations

import random
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg

from tests.warehouse.many_rows import note_load

SEED, MATCHES, LOADS = 20261223, 2_000, 3
START = datetime(2026, 10, 1, tzinfo=UTC)
PATCHES = ("14.2", "14.3", "14.4", "15.0")              # no seed knows 15.0
CHAMPIONS = ("ch_a", "ch_b", "ch_c", "ch_d", "ch_e", "ch_f", "ch_x")       # nor ch_x
REGIONS = ("EUW", "NA", "KR")
SENTINEL = "player_id_sentinel"                         # the gates' flag for ids like "0"
FLAGS = ("gold_range", "Zulu_first", "clock_skew")      # byte order puts the capital first
COLUMNS = ("event_id", "event_type", "schema_version", "event_time", "match_id", "match_seq",
           "patch_version", "region", "player_id", "champion_id", "team", "victim_id", "item_id",
           "gold", "winning_team", "duration_s", "quality_flags", "origin", "source", "load_id")
Row = dict[str, Any]


def event(kind: str, match: str, at: datetime, patch: str, region: str, **more: Any) -> Row:
    """One row of raw.events; what is not said is NULL."""
    return {**dict.fromkeys(COLUMNS), "event_type": kind, "schema_version": 1, "event_time": at,
            "match_id": match, "patch_version": patch, "region": region, "quality_flags": [],
            "source": "silver", "load_id": 1, **more}


def _match(r: random.Random, n: int) -> list[Row]:
    """One match, first as it should be, then with its oddities."""
    match, patch, region = f"r{n:04d}", r.choice(PATCHES), r.choice(REGIONS)
    begin = START + timedelta(minutes=45 * n, seconds=r.randrange(60))

    def at() -> datetime:
        return begin + timedelta(milliseconds=r.randrange(1_800_000))

    def new(kind: str, when: datetime | None = None, **more: Any) -> Row:
        return event(kind, match, when or at(), patch, region, **more)

    size = r.choice((1, 2, 3))
    # Few regulars, who play often, and guests who play once ever: both kinds must be "known".
    names = r.sample([f"p{i}" for i in range(60)], 2 * size - 1) + [f"guest{n}"]
    r.shuffle(names)
    picks = [new("champion_pick", player_id=p, champion_id=r.choice(CHAMPIONS),
                 team="blue" if i < size else "red") for i, p in enumerate(names)]
    kills = [new("kill", player_id=k, victim_id=v, champion_id=r.choice(CHAMPIONS))
             for k, v in (r.sample(names, 2) for _ in range(r.randrange(6)))]
    buys = [new("item_purchase", player_id=r.choice(names), item_id=f"it{r.randrange(9)}",
                gold=r.randrange(1, 3000)) for _ in range(r.randrange(8))]
    starts = [new("match_start", begin)]
    ends = [new("match_end", begin + timedelta(seconds=1800),
                winning_team=r.choice(("blue", "red")), duration_s=r.randrange(600, 1800))]

    def often(share: float) -> bool:
        return r.random() < share

    # --- picks: missing, doubled, without a player, a champion, a patch or a team
    if often(0.05):
        picks = []
    elif often(0.08):
        picks.pop()
    if picks and often(0.08):
        r.choice(picks)["player_id"] = None
    if len(picks) > 1 and often(0.08):                   # one id on two picks
        picks[0]["player_id"] = picks[-1]["player_id"]
    if picks and often(0.08):
        r.choice(picks).update(player_id="0", quality_flags=[SENTINEL])
        if kills:
            r.choice(kills)["player_id"] = "0"
    if len(picks) > 1 and often(0.15):                   # one champion twice
        picks[1]["champion_id"] = picks[0]["champion_id"]
    if picks and often(0.05):
        r.choice(picks)["champion_id"] = None
    if picks and often(0.03):
        r.choice(picks)["team"] = None
    # --- actions of players who have no pick, or without a player
    if kills and often(0.10):
        r.choice(kills)["victim_id"] = r.choice((None, "nobody"))
    if buys and often(0.10):
        r.choice(buys)["player_id"] = r.choice((None, "nobody"))
    if buys and often(0.05):
        r.choice(buys)["gold"] = None
    # --- start and end
    if often(0.06):
        starts = []
    elif often(0.05):
        starts.append(new("match_start", begin + timedelta(seconds=r.randrange(1, 300))))
    if often(0.06):
        ends = []
    elif often(0.05):
        ends.append(new("match_end", begin + timedelta(seconds=1900),
                        winning_team=r.choice(("blue", "red")), duration_s=r.randrange(600, 1800)))
    if ends and often(0.04):
        ends[0]["winning_team"] = None
    rows = starts + picks + kills + buys + ends
    if not rows:
        rows = [new("item_purchase", player_id="nobody", item_id="it0", gold=5)]
    # --- the envelope
    for i, row in enumerate(rows):
        row.update(event_id=f"{match}-{i:02d}", match_seq=i + 1)
    if often(0.05):
        r.choice(rows)["region"] = r.choice(REGIONS)
    if often(0.05):
        r.choice(rows)["patch_version"] = r.choice(PATCHES)
    if often(0.03):
        r.choice(rows)["patch_version"] = None
    if often(0.03):
        r.choice(rows)["region"] = None
    # The last number and one in the middle are two cases: only one of them moves the maximum.
    odd = rows[-1] if often(0.5) else r.choice(rows)
    if often(0.06):
        odd["match_seq"] = None
    elif often(0.06):                                    # doubled
        odd["match_seq"] = r.choice(rows)["match_seq"]
    elif often(0.05):                                    # a gap
        odd["match_seq"] = len(rows) + 1
    elif often(0.03):                                    # 0 instead of 1
        rows[0]["match_seq"] = 0
    if often(0.03):
        for row in rows:                                 # starts at 2, without a gap
            row["match_seq"] = row["match_seq"] and row["match_seq"] + 1
    if often(0.10):
        r.choice(rows)["quality_flags"] += r.sample(FLAGS, r.choice((1, 2)))
        if often(0.5):
            r.choice(rows)["quality_flags"] += r.sample(FLAGS, 2)
    if often(0.10):
        r.choice(rows)["quality_flags"] = None           # written before Phase 3
    if often(0.10):
        r.choice(rows).update(source="late")
    if often(0.08):
        r.choice(rows).update(origin="replay", source=r.choice(("silver", "late")))
    return rows


def random_rows() -> list[Row]:
    """All events, each with the load that brings it. Most matches come in one load; every sixth
    gets some events later."""
    r = random.Random(SEED)
    out: list[Row] = []
    for n in range(MATCHES):
        rows, first = _match(r, n), r.randint(1, LOADS)
        for row in rows:
            row["load_id"] = first
        if first < LOADS and r.random() < 1 / 6:
            for row in r.sample(rows, r.randint(1, max(1, len(rows) // 3))):
                row["load_id"] = r.randint(first + 1, LOADS)
        out += rows
    out += [{**event("item_purchase", "", START, "14.3", "EUW"), "match_id": None,
             "event_id": f"no-match-{i}", "load_id": i} for i in range(1, LOADS + 1)]
    return out


def load_rows(conn: psycopg.Connection[Any], load_id: int, rows: Sequence[Row]) -> None:
    """Load `load_id`, straight into raw: no lake and no loader."""
    with conn.transaction():
        with conn.cursor().copy(f"copy raw.events ({', '.join(COLUMNS)}) from stdin") as copy:
            for row in rows:
                copy.write_row([load_id if c == "load_id" else row[c] for c in COLUMNS])
        note_load(conn, load_id, len(rows))


def total(buys: Iterable[Mapping[str, Any]]) -> int | None:
    """A sum with a missing price in it is not known (DR.3)."""
    prices = [b["gold"] for b in buys]
    return None if None in prices else sum(prices)


# --- the players, from D6.2's text ------------------------------------------------------------
def players(rows: Iterable[Mapping[str, Any]], matches: Sequence[Mapping[str, Any]]
            ) -> tuple[list[Row], list[Row], dict[str, Row]]:
    """(one row per accepted pick, one row per player, what no player row can hold per match).

    - "One row per accepted pick." Its team won if it is the match's one winner; without exactly
      one winner that is not known.
    - "A player is known if the id is no placeholder and no other pick of the match has it. For
      the others the counts are NULL, not guessed."
    - "What no player row can hold is counted per match."
    - "A sum of gold with a missing price in it is NULL." (DR.3)
    """
    winners = {m["match_id"]: m["winning_team"] for m in matches}
    by_match: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for row in rows:
        if row["match_id"] is not None:
            by_match[row["match_id"]].append(row)
    out: list[Row] = []
    rest: dict[str, Row] = {}
    seen: dict[str, list[tuple[Mapping[str, Any], bool]]] = defaultdict(list)
    for match, events in by_match.items():
        picks = [e for e in events if e["event_type"] == "champion_pick"]
        kills = [e for e in events if e["event_type"] == "kill"]
        buys = [e for e in events if e["event_type"] == "item_purchase"]
        ids = Counter(p["player_id"] for p in picks)
        known = set()
        for p in picks:
            name, winner = p["player_id"], winners[match]
            placeholder = SENTINEL in (p["quality_flags"] or [])
            if name is not None:
                seen[name].append((p, placeholder))
            row: Row = {"pick_event_id": p["event_id"], "match_id": match,
                        "picked_at": p["event_time"], "patch_version": p["patch_version"],
                        "player_id": name, "champion_id": p["champion_id"], "team": p["team"],
                        "won": None if None in (p["team"], winner) else p["team"] == winner,
                        "player_known": False,
                        "kills": None, "deaths": None, "items": None, "gold_spent": None}
            if name is not None and not placeholder and ids[name] == 1:
                known.add(name)
                mine = [b for b in buys if b["player_id"] == name]
                row.update(player_known=True,
                           kills=sum(k["player_id"] == name for k in kills),
                           deaths=sum(k["victim_id"] == name for k in kills),
                           items=len(mine), gold_spent=total(mine))
            out.append(row)
        others = [b for b in buys if b["player_id"] not in known]
        rest[match] = {
            "n_kills": len(kills), "n_purchases": len(buys),
            "gold_spent": total(buys),
            "kills_without_player": sum(k["player_id"] not in known for k in kills),
            "deaths_without_player": sum(k["victim_id"] not in known for k in kills),
            "purchases_without_player": len(others),
            "gold_without_player": total(others)}
    people = [{"player_id": name, "is_placeholder": any(flag for _, flag in found),
               "first_pick_at": min(p["event_time"] for p, _ in found),
               "last_pick_at": max(p["event_time"] for p, _ in found),
               "n_matches": len({p["match_id"] for p, _ in found})}
              for name, found in seen.items()]
    return out, people, rest
