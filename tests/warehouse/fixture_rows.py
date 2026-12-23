"""The rows of the warehouse fixture lake, by cut, and what they must give (Phase 6, D6.1).

Plain data, no Spark and no Postgres. Written by hand before the loader and the dbt models.
Cut 2 is exactly the shared gold corpus (tests/gold_corpus.py), so its expected tables are the
corpus' own. Cut 1 is a part of it; cut 3 adds the rows below. What each cut is for:

  cut 1  the two oldest files lack quality_flags, origin and replay_id, as on the live lake;
  cut 2  a late event for the old match m02, a replayed one (into late) for the old match m09;
  ----   OPTIMIZE of silver: old rows in new files (dataChange=false);
  cut 3  a late match_end for m04 and a replayed pick for m05: both become complete;
         m17 empty strings, characters that COPY has to escape, flags whose order depends on
         the collation, and an event in the year 2999 (nanoseconds overflow in 2262);
         m18 two players with the id "0", with kills and purchases by "0";
         m19 one player id with two picks;
         m20 patch 14.3, starts 5 s before 14.4 is released and ends after it;
         m21 an old patch, played a month earlier, every event late;
         m22 a champion and a patch that no seed knows; m23 the champion on a known patch.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from tests import gold_corpus as gc
from tests.gold_corpus import SENTINEL, end, kill, pick, r, start, t

RELEASE_14_4 = t(10, 0)                       # the test seeds' release of patch 14.4
ODD = 'tab\t nl\n cr\r bs\\ \\N \\. "q" \'s\' {a,b} NULL'
FAR_FUTURE = datetime(2999, 1, 1, tzinfo=UTC)
ODD_FLAGS = ["", "NULL", "a,b", "Zeta", "alpha"]
OCT = datetime(2026, 10, 20, 18, 0, tzinfo=UTC)
_B = RELEASE_14_4


def item(match: int, seq: int, player: str, champ: str, item_id: str, gold: int,
         **kw: Any) -> dict[str, Any]:
    return r(match, seq, "item_purchase", player_id=player, champion_id=champ, item_id=item_id,
             gold=gold, **kw)


def _old_patch(seq: int) -> dict[str, Any]:
    return {"patch": "14.2", "source": "late", "when": OCT + timedelta(minutes=seq)}


EXTRA: list[dict[str, Any]] = [
    # two old matches change
    end(4, 5, "red", 720, source="late"),
    pick(5, 5, "red", "ch_d", origin="replay"),
    # m17 2v2, red wins
    start(17, victim_id="", item_id="", flags=["unexpected_field"]),
    pick(17, 2, "blue", "ch_a"), pick(17, 3, "blue", "ch_c"),
    pick(17, 4, "red", "ch_b"), pick(17, 5, "red", "ch_d"),
    kill(17, 6, player_id="p_170002", victim_id="p_170004"),
    kill(17, 7, player_id="p_170004", victim_id="p_170002", champion_id="ch_b"),
    kill(17, 8, player_id="p_170002", victim_id="p_170005", flags=ODD_FLAGS),
    item(17, 9, "p_170002", "ch_a", ODD, 100),
    item(17, 10, "p_170002", "ch_a", "it_ünï✓", 250),
    item(17, 11, "p_170005", "ch_d", "NULL", 400),
    end(17, 12, "red", 700, when=FAR_FUTURE, flags=["future_event_time"]),
    # m18 2v2, blue wins; "0" picks on both sides
    start(18), pick(18, 2, "blue", "ch_e", player="0", flags=SENTINEL),
    pick(18, 3, "blue", "ch_a"), pick(18, 4, "red", "ch_f", player="0", flags=SENTINEL),
    pick(18, 5, "red", "ch_b"),
    kill(18, 6, player_id="0", victim_id="p_180005", champion_id="ch_e", flags=SENTINEL),
    kill(18, 7, player_id="p_180003", victim_id="0"),
    item(18, 8, "0", "ch_f", "it_x", 500, flags=SENTINEL),
    item(18, 9, "p_180005", "ch_b", "it_y", 300),
    end(18, 10, "blue", 660),
    # m19 1v1, blue wins; the same player id on both sides
    start(19), pick(19, 2, "blue", "ch_c", player="p_190009"),
    pick(19, 3, "red", "ch_e", player="p_190009"),
    kill(19, 4, player_id="p_190009", victim_id="p_190009", champion_id="ch_c",
         flags=["self_kill"]),
    end(19, 5, "blue", 600),
    # m20 1v1 across the release of 14.4, red wins
    start(20, when=_B - timedelta(seconds=5)),
    pick(20, 2, "blue", "ch_a", when=_B - timedelta(seconds=3)),
    pick(20, 3, "red", "ch_b", when=_B + timedelta(seconds=1)),
    end(20, 4, "red", 600, when=_B + timedelta(seconds=595)),
    # m21 1v1 on patch 14.2, every event late, blue wins
    start(21, **_old_patch(1)), pick(21, 2, "blue", "ch_a", **_old_patch(2)),
    pick(21, 3, "red", "ch_b", **_old_patch(3)),
    kill(21, 4, player_id="p_210002", victim_id="p_210003", **_old_patch(4)),
    item(21, 5, "p_210003", "ch_b", "it_z", 200, **_old_patch(5)),
    end(21, 6, "blue", 610, **_old_patch(6)),
    # m22 unknown champion and unknown patch, blue wins; m23 unknown champion, red wins
    start(22, patch="15.9"), pick(22, 2, "blue", "ch_zz", patch="15.9"),
    pick(22, 3, "red", "ch_a", patch="15.9"), end(22, 4, "blue", 600, patch="15.9"),
    start(23, region="KR"), pick(23, 2, "blue", "ch_zz", region="KR"),
    pick(23, 3, "red", "ch_b", region="KR"), end(23, 4, "red", 600, region="KR"),
]

_LEGACY = ("m11", None)                       # written before Phase 3: the oldest files
_NEW_IN_2 = ("m13", "m14", "m15", "m16")
_LATE_IN_2 = [x for x in gc.ROWS if x["source"] == "late"]

LEGACY_ROWS = [x for x in gc.ROWS if x["match_id"] in _LEGACY]
CUT1_ROWS = [x for x in gc.ROWS if x["source"] == "silver"
             and x["match_id"] not in (*_LEGACY, *_NEW_IN_2)]
CUT2_ROWS = [x for x in gc.ROWS if x["match_id"] in _NEW_IN_2] + _LATE_IN_2
CUT3_ROWS = EXTRA
ROWS_AT: dict[int, list[dict[str, Any]]] = {
    1: LEGACY_ROWS + CUT1_ROWS, 2: LEGACY_ROWS + CUT1_ROWS + CUT2_ROWS,
    3: LEGACY_ROWS + CUT1_ROWS + CUT2_ROWS + CUT3_ROWS}

# Matches that an event of the load touches, by cut (cut 1: all of them).
TOUCHED = {2: {"m02", "m09", *_NEW_IN_2},
           3: {"m04", "m05", "m17", "m18", "m19", "m20", "m21", "m22", "m23"}}

# --- expected at cut 3, written by hand -----------------------------------------------------
_CHANGED = [
    ("m04", "14.3", 1, "EUW", t(4, 1), t(4, 5), 720, "red", 1, 1, 5, 1, 0, 0, [], [], True),
    ("m05", "14.3", 1, "EUW", t(5, 1), t(5, 6), 800, "blue", 2, 2, 6, 0, 1, 0, [], [], True),
    ("m17", "14.3", 1, "EUW", t(17, 1), FAR_FUTURE, 700, "red", 2, 2, 12, 0, 0, 3,
     ["", "NULL", "Zeta", "a,b", "alpha", "future_event_time", "unexpected_field"], [], True),
    ("m18", "14.3", 1, "EUW", t(18, 1), t(18, 10), 660, "blue", 2, 2, 10, 0, 0, 4,
     ["player_id_sentinel"], [], True),
    ("m19", "14.3", 1, "EUW", t(19, 1), t(19, 5), 600, "blue", 1, 1, 5, 0, 0, 1,
     ["self_kill"], [], True),
    ("m20", "14.3", 1, "EUW", _B - timedelta(seconds=5), _B + timedelta(seconds=595), 600,
     "red", 1, 1, 4, 0, 0, 0, [], [], True),
    ("m21", "14.2", 1, "EUW", OCT + timedelta(minutes=1), OCT + timedelta(minutes=6), 610,
     "blue", 1, 1, 6, 6, 0, 0, [], [], True),
    ("m22", "15.9", 1, "EUW", t(22, 1), t(22, 4), 600, "blue", 1, 1, 4, 0, 0, 0, [], [], True),
    ("m23", "14.3", 1, "KR", t(23, 1), t(23, 4), 600, "red", 1, 1, 4, 0, 0, 0, [], [], True),
]
_new = {m[0]: dict(zip(gc.MATCH_COLUMNS, m, strict=True)) for m in _CHANGED}
EXPECTED_MATCHES_3 = ([_new.pop(m["match_id"], m) for m in gc.EXPECTED_MATCHES]
                      + list(_new.values()))

# On top of the corpus' own table (tests/gold_corpus.py, "worked out side by side"):
#   ch_a 14.3: m04 L, m05 W, m17 L (flagged), m18 W (flagged), m20 L
#   ch_b 14.3: m04 W, m05 W, m17 W (flagged), m18 L (flagged), m20 W, m23 W
#   ch_c 14.3: m05 L, m17 L (flagged), m19 W (flagged)
#   ch_d 14.3: m05 L, m17 W (flagged)
#   ch_e 14.3: m18 W (flagged), m19 L (flagged);  ch_f 14.3: m18 L (flagged)
#   14.2: m21 ch_a W, ch_b L;  15.9: m22 ch_zz W, ch_a L;  ch_zz 14.3: m23 L
_S3 = [
    ("ch_a", "14.2", 1, 1, 0), ("ch_a", "14.3", 10, 4, 3), ("ch_a", "14.4", 1, 0, 0),
    ("ch_a", "15.9", 1, 0, 0), ("ch_b", "14.2", 1, 0, 0), ("ch_b", "14.3", 10, 6, 3),
    ("ch_b", "14.4", 2, 2, 0), ("ch_c", "14.3", 8, 3, 2), ("ch_d", "14.3", 6, 4, 1),
    ("ch_e", "14.3", 5, 3, 2), ("ch_f", "14.3", 5, 2, 1), ("ch_zz", "14.3", 1, 0, 0),
    ("ch_zz", "15.9", 1, 1, 0),
]
EXPECTED_STATS_3 = [{"champion_id": c, "patch_version": p, "games": g, "wins": w,
                     "win_rate": w / g, "games_with_flags": f} for c, p, g, w, f in _S3]

EXPECTED_MATCHES_AT = {2: gc.EXPECTED_MATCHES, 3: EXPECTED_MATCHES_3}
EXPECTED_STATS_AT = {2: gc.EXPECTED_STATS, 3: EXPECTED_STATS_3}

# --- the columns that only the lake has ------------------------------------------------------
TOPIC = "game-events"
REPLAY_ID = "rp-fixture"


def lake_row(row: dict[str, Any], offset: int) -> dict[str, Any]:
    """The row with the columns that the job adds, all made up from the row and its offset."""
    match = row["match_id"] or ""
    return {**{k: v for k, v in row.items() if k != "source"}, "schema_version": 1,
            "event_date": row["event_time"].date(), "kafka_key": row["match_id"],
            "kafka_topic": TOPIC, "kafka_partition": sum(match.encode()) % 6,
            "kafka_offset": offset, "kafka_timestamp": gc.T0, "bronze_ingest_time": gc.T0,
            "silver_query_id": "fixture", "silver_batch_id": 0, "silver_inserted_at": gc.T0,
            "replay_id": REPLAY_ID if row["origin"] == "replay" else None,
            "watermark_used": gc.T0, "lag_behind_wm_ms": 0}


def lake_rows(cut: int) -> list[dict[str, Any]]:
    """Every row at `cut` as the lake holds it, plus `source`."""
    return [{**lake_row(x, i), "source": x["source"]} for i, x in enumerate(ROWS_AT[cut])]

# --- one row per pick: expected player rows, written by hand ---------------------------------
# Every pick has 0 kills, deaths, items and gold, except these. None: the player is not known.
_COUNTS: dict[str, tuple[int, int, int, int] | None] = {
    "m02-2": (0, 0, 1, 300),                                   # the late purchase
    "m08-2": None,                                             # the id "0"
    "m17-2": (2, 1, 2, 350), "m17-4": (1, 1, 0, 0), "m17-5": (0, 1, 1, 400),
    "m18-2": None, "m18-3": (1, 0, 0, 0), "m18-4": None, "m18-5": (0, 1, 1, 300),
    "m19-2": None, "m19-3": None,                              # one id, two picks
    "m21-2": (1, 0, 0, 0), "m21-3": (0, 1, 1, 200)}
# Per match: kills, deaths, purchases and gold that no player row can hold. All others: 0.
WITHOUT_PLAYER = {"m01": (1, 1, 0, 0), "m04": (1, 1, 0, 0), "m07": (2, 2, 0, 0),
                  "m08": (1, 1, 0, 0), "m18": (1, 1, 1, 500), "m19": (1, 1, 0, 0)}


def expected_players(cut: int) -> list[dict[str, Any]]:
    winner = {m["match_id"]: m["winning_team"] for m in EXPECTED_MATCHES_AT[cut]}
    out = []
    for x in ROWS_AT[cut]:
        if x["event_type"] != "champion_pick":
            continue
        counts = _COUNTS.get(x["event_id"], (0, 0, 0, 0))
        won = None if winner[x["match_id"]] is None else x["team"] == winner[x["match_id"]]
        out.append({"pick_event_id": x["event_id"], "match_id": x["match_id"],
                    "picked_at": x["event_time"], "patch_version": x["patch_version"],
                    "player_id": x["player_id"], "player_known": counts is not None,
                    "champion_id": x["champion_id"], "team": x["team"], "won": won,
                    **dict(zip(("kills", "deaths", "items", "gold_spent"),
                               counts or (None,) * 4, strict=True))})
    return out
