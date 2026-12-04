"""The shared gold corpus (Phase 3 slice 4 plan 5.1; DECISIONS D3.9): plain data, no Spark.

Input rows shaped like silver/late rows (plus `source`), and the two gold tables and the
run counts EXPECTED from them, written out by hand before either implementation existed.
Two independent implementations must give exactly these:
  * gold's Spark job:       tests/spark/test_gold.py  (streaming/gold.py)
  * verify's stdlib oracle: tests/unit/test_oracle_gold.py  (streaming/oracle_gold.py)

The champion unit is the (match_id, team) side (approved change 1): `games` = distinct
sides of complete matches with a pick of the champion on that patch, `wins` = those sides
that won, `games_with_flags` = those sides whose match has a flagged row. A mirror pick
(m13) is two games, one win; the same champion twice on one side (m14) is one game; a pick
with a NULL patch (m15, legacy only: H7 needs the envelope) is left out of the stats and
counted in `picks_without_patch`.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

T0 = datetime(2026, 11, 20, 12, 0, 0, tzinfo=UTC)
FUTURE = timedelta(days=1)

ROW_FIELDS = ("event_id", "event_type", "event_time", "match_id", "match_seq",
              "patch_version", "region", "player_id", "champion_id", "team", "victim_id",
              "item_id", "gold", "winning_team", "duration_s", "quality_flags", "origin",
              "source")


def t(match: int, seq: int) -> datetime:
    """Event time of match `match`'s event `seq`."""
    return T0 + timedelta(hours=match, minutes=seq)


def r(match: int, seq: int, kind: str, *, event_id: str | None = None,
      match_id: str | None = "", when: datetime | None = None, patch: str | None = "14.3",
      region: str = "EUW", flags: list[str] | None = None, origin: str | None = None,
      source: str = "silver", **fields: Any) -> dict[str, Any]:
    """One input row. Defaults: match id m<NN>, event id m<NN>-<seq>, no flags (an empty
    array, as the stream writes), stream origin (NULL), silver."""
    mid = f"m{match:02d}" if match_id == "" else match_id
    row: dict[str, Any] = {k: None for k in ROW_FIELDS}
    row.update(event_id=event_id or f"{mid}-{seq}", event_type=kind,
               event_time=when or t(match, seq), match_id=mid, match_seq=seq,
               patch_version=patch, region=region,
               quality_flags=[] if flags is None else flags, origin=origin, source=source)
    row.update(fields)
    return row


def pick(match: int, seq: int, team: str, champ: str, player: str | None = None,
         **kw: Any) -> dict[str, Any]:
    return r(match, seq, "champion_pick", team=team, champion_id=champ,
             player_id=player or f"p_{match:02d}{seq:04d}", **kw)


def start(match: int, seq: int = 1, **kw: Any) -> dict[str, Any]:
    return r(match, seq, "match_start", **kw)


def end(match: int, seq: int, winner: str, duration: int, **kw: Any) -> dict[str, Any]:
    return r(match, seq, "match_end", winning_team=winner, duration_s=duration, **kw)


def kill(match: int, seq: int, **kw: Any) -> dict[str, Any]:
    kw.setdefault("player_id", "p_000001")
    kw.setdefault("victim_id", "p_000002")
    return r(match, seq, "kill", champion_id=kw.pop("champion_id", "ch_a"), **kw)


SENTINEL = ["player_id_sentinel"]

ROWS: list[dict[str, Any]] = [
    # m01 clean 1v1, blue wins
    start(1), pick(1, 2, "blue", "ch_a"), pick(1, 3, "red", "ch_b"), kill(1, 4),
    end(1, 5, "blue", 600),
    # m02 3v3, one late row (an item)
    start(2), pick(2, 2, "blue", "ch_a"), pick(2, 3, "blue", "ch_c"),
    pick(2, 4, "blue", "ch_d"), pick(2, 5, "red", "ch_b"), pick(2, 6, "red", "ch_e"),
    pick(2, 7, "red", "ch_f"),
    r(2, 8, "item_purchase", player_id="p_020002", champion_id="ch_a", item_id="it_x",
      gold=300, source="late"),
    end(2, 9, "red", 900),
    # m03 a kill missing (seq 4): X2 only, still complete
    start(3), pick(3, 2, "blue", "ch_c"), pick(3, 3, "red", "ch_d"), end(3, 5, "red", 700),
    # m04 no match_end: X1
    start(4), pick(4, 2, "blue", "ch_a"), pick(4, 3, "red", "ch_b"), kill(4, 4),
    # m05 2v2 with one red pick missing (seq 5): X2 and X3
    start(5), pick(5, 2, "blue", "ch_a"), pick(5, 3, "blue", "ch_b"),
    pick(5, 4, "red", "ch_c"), end(5, 6, "blue", 800),
    # m06 two match_end rows: X4
    start(6), pick(6, 2, "blue", "ch_a"), pick(6, 3, "red", "ch_b"),
    end(6, 4, "blue", 600), end(6, 5, "red", 610),
    # m07 two event ids with match_seq 4: X2, complete
    start(7), pick(7, 2, "blue", "ch_e"), pick(7, 3, "red", "ch_f"),
    kill(7, 4, event_id="m07-4a"), kill(7, 4, event_id="m07-4b"), end(7, 5, "blue", 650),
    # m08 the four soft flags; the winner comes from match_end only
    start(8), pick(8, 2, "blue", "ch_a", player="0", flags=SENTINEL),
    pick(8, 3, "red", "ch_b", winning_team="red", flags=["unexpected_field"]),
    kill(8, 4, player_id="p_000081", victim_id="p_000081", champion_id="ch_b",
         flags=["self_kill"]),
    end(8, 5, "blue", 620, when=t(8, 5) + FUTURE, flags=["future_event_time"]),
    # m09 a replayed SEA match; its match_start was replayed into late
    start(9, region="SEA", origin="replay", source="late"),
    pick(9, 2, "blue", "ch_c", region="SEA", origin="replay"),
    pick(9, 3, "red", "ch_a", region="SEA", origin="replay"),
    end(9, 4, "blue", 640, region="SEA", origin="replay"),
    # m10 patch 14.4
    start(10, patch="14.4"), pick(10, 2, "blue", "ch_a", patch="14.4"),
    pick(10, 3, "red", "ch_b", patch="14.4"), end(10, 4, "red", 600, patch="14.4"),
    # m11 legacy rows: quality_flags NULL (written before Phase 3), origin NULL
    start(11, flags=None), pick(11, 2, "blue", "ch_d"), pick(11, 3, "red", "ch_e"),
    end(11, 4, "blue", 600),
    # a legacy row without a match id: left out, counted
    kill(12, 1, event_id="orphan-1", match_id=None),
    # m13 mirror pick: ch_f on both sides, blue wins
    start(13), pick(13, 2, "blue", "ch_f"), pick(13, 3, "red", "ch_f"),
    end(13, 4, "blue", 600),
    # m14 the same champion twice on one side (2v2), red wins
    start(14), pick(14, 2, "blue", "ch_b"), pick(14, 3, "blue", "ch_b"),
    pick(14, 4, "red", "ch_c"), pick(14, 5, "red", "ch_d"), end(14, 6, "red", 600),
    # m15 a pick with a NULL patch (legacy only)
    start(15), pick(15, 2, "blue", "ch_e", patch=None), pick(15, 3, "red", "ch_c"),
    end(15, 4, "blue", 600),
    # m16 two patches in one match: match patch NULL; each pick keeps its own patch (F8)
    start(16), pick(16, 2, "blue", "ch_a"), pick(16, 3, "red", "ch_b", patch="14.4"),
    end(16, 4, "red", 600),
]
# Legacy rows in m11 (quality_flags NULL): every m11 row.
for _row in ROWS:
    if _row["match_id"] == "m11" or _row["event_id"] == "orphan-1":
        _row["quality_flags"] = None

MATCH_COLUMNS = ("match_id", "patch_version", "n_patches", "region", "start_time",
                 "end_time", "duration_s", "winning_team", "blue_picks", "red_picks",
                 "n_events", "n_late", "n_replayed", "n_flagged", "flags", "x_checks",
                 "complete")
STAT_COLUMNS = ("champion_id", "patch_version", "games", "wins", "win_rate",
                "games_with_flags")
ALL_FLAGS = ["future_event_time", "player_id_sentinel", "self_kill", "unexpected_field"]

# --- expected, written by hand -------------------------------------------------------------
_M = [
    ("m01", "14.3", 1, "EUW", t(1, 1), t(1, 5), 600, "blue", 1, 1, 5, 0, 0, 0, [], [], True),
    ("m02", "14.3", 1, "EUW", t(2, 1), t(2, 9), 900, "red", 3, 3, 9, 1, 0, 0, [], [], True),
    ("m03", "14.3", 1, "EUW", t(3, 1), t(3, 5), 700, "red", 1, 1, 4, 0, 0, 0, [], ["X2"],
     True),
    ("m04", "14.3", 1, "EUW", t(4, 1), None, None, None, 1, 1, 4, 0, 0, 0, [], ["X1"],
     False),
    ("m05", "14.3", 1, "EUW", t(5, 1), t(5, 6), 800, "blue", 2, 1, 5, 0, 0, 0, [],
     ["X2", "X3"], False),
    ("m06", "14.3", 1, "EUW", t(6, 1), t(6, 4), None, None, 1, 1, 5, 0, 0, 0, [], ["X4"],
     False),
    ("m07", "14.3", 1, "EUW", t(7, 1), t(7, 5), 650, "blue", 1, 1, 6, 0, 0, 0, [], ["X2"],
     True),
    ("m08", "14.3", 1, "EUW", t(8, 1), t(8, 5) + FUTURE, 620, "blue", 1, 1, 5, 0, 0, 4,
     ALL_FLAGS, [], True),
    ("m09", "14.3", 1, "SEA", t(9, 1), t(9, 4), 640, "blue", 1, 1, 4, 1, 4, 0, [], [], True),
    ("m10", "14.4", 1, "EUW", t(10, 1), t(10, 4), 600, "red", 1, 1, 4, 0, 0, 0, [], [],
     True),
    ("m11", "14.3", 1, "EUW", t(11, 1), t(11, 4), 600, "blue", 1, 1, 4, 0, 0, 0, [], [],
     True),
    ("m13", "14.3", 1, "EUW", t(13, 1), t(13, 4), 600, "blue", 1, 1, 4, 0, 0, 0, [], [],
     True),
    ("m14", "14.3", 1, "EUW", t(14, 1), t(14, 6), 600, "red", 2, 2, 6, 0, 0, 0, [], [],
     True),
    ("m15", "14.3", 1, "EUW", t(15, 1), t(15, 4), 600, "blue", 1, 1, 4, 0, 0, 0, [], [],
     True),
    ("m16", None, 2, "EUW", t(16, 1), t(16, 4), 600, "red", 1, 1, 4, 0, 0, 0, [], [], True),
]
EXPECTED_MATCHES: list[dict[str, Any]] = [dict(zip(MATCH_COLUMNS, m, strict=True))
                                          for m in _M]

# (champion, patch): games = sides, wins, games_with_flags. Worked out side by side:
#   ch_a 14.3: m01 blue W, m02 blue L, m08 blue W (flagged), m09 red L, m16 blue L
#   ch_a 14.4: m10 blue L
#   ch_b 14.3: m01 red L, m02 red W, m08 red L (flagged), m14 blue L (two picks, one side)
#   ch_b 14.4: m10 red W, m16 red W
#   ch_c 14.3: m02 blue L, m03 blue L, m09 blue W, m14 red W, m15 red L
#   ch_d 14.3: m02 blue L, m03 red W, m11 blue W, m14 red W
#   ch_e 14.3: m02 red W, m07 blue W, m11 red L        (m15's ch_e has a NULL patch: out)
#   ch_f 14.3: m02 red W, m07 red L, m13 blue W, m13 red L (mirror pick)
#   m04, m05, m06 are not complete: none of their picks count.
_S = [
    ("ch_a", "14.3", 5, 2, 1),
    ("ch_a", "14.4", 1, 0, 0),
    ("ch_b", "14.3", 4, 1, 1),
    ("ch_b", "14.4", 2, 2, 0),
    ("ch_c", "14.3", 5, 2, 0),
    ("ch_d", "14.3", 4, 3, 0),
    ("ch_e", "14.3", 3, 2, 0),
    ("ch_f", "14.3", 4, 2, 0),
]
EXPECTED_STATS: list[dict[str, Any]] = [
    {"champion_id": c, "patch_version": p, "games": g, "wins": w, "win_rate": w / g,
     "games_with_flags": f} for c, p, g, w, f in _S]

EXPECTED_COUNTS: dict[str, Any] = {
    "matches_total": 15, "matches_complete": 12,
    "x_counts": {"X1": 1, "X2": 3, "X3": 1, "X4": 1},
    "input_silver_rows": 72, "input_late_rows": 2, "rows_without_match": 1,
    "picks_without_patch": 1, "picks_without_champion": 0,
    "match_results_rows": 15, "champion_patch_stats_rows": 8,
}
