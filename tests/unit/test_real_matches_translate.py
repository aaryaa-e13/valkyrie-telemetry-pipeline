"""Unit tests for research/real_matches/translate.py. Every match, player and number here is
invented, and this file holds no studio or game name."""

from __future__ import annotations

import copy
import json
import random
import re
import uuid
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from research.real_match_data import compare_schema as cs
from research.real_matches import translate as tr
from simulator.avro_codec import Encoder
from simulator.events import EventType
from streaming.oracle_gates import classify

START = 1_700_000_000_000                 # epoch ms, invented
SECRET = b"only for this test"
KILL, BUY, UNDO, END = "CHAMPION_KILL", "ITEM_PURCHASED", "ITEM_UNDO", "GAME_END"


def buy(ms: int, seat: int, item: int = 55) -> dict[str, Any]:
    return {"type": BUY, "timestamp": ms, "participantId": seat, "itemId": item}


def kill(ms: int, killer: int, victim: int, helpers: list[int] | None = None) -> dict[str, Any]:
    e = {"type": KILL, "timestamp": ms, "killerId": killer, "victimId": victim, "bounty": 300}
    return e if helpers is None else {**e, "assistingParticipantIds": helpers}


PLAY = [buy(1000, 1), buy(1000, 1), buy(2000, 0, 56), buy(2000, 2), buy(9000, 1),
        kill(30_000, 3, 7, [4, 5]), kill(40_000, 0, 8), kill(50_000, 9, 1),
        {"type": UNDO, "timestamp": 3000, "participantId": 2, "beforeId": 55, "afterId": 0,
         "goldGain": 300},
        {"type": "WARD_PLACED", "timestamp": 50_000, "creatorId": 0, "wardType": "UNDEFINED"},
        {"type": "NEVER_SEEN", "timestamp": 51_000}]


def make(n: int = 1001, play: list[dict[str, Any]] | None = None, server: str = "SG2"
         ) -> tuple[dict[str, Any], dict[str, Any]]:
    """An invented match of 1,500 s that seats 1 to 5 win: its summary and its timeline."""
    mid, players = f"XX9_{n}", [f"puuid-{n}-{s:04d}" for s in range(1, 11)]
    end = {"type": END, "timestamp": 1_500_000, "realTimestamp": START + 1_500_250,
           "gameId": n, "winningTeam": 100}
    match = {"metadata": {"matchId": mid, "participants": players},
             "info": {"gameId": n, "gameName": f"lobby-{mid}", "gameStartTimestamp": START,
                      "gameDuration": 1500, "gameVersion": "77.4.123.4567", "platformId": server,
                      "participants": [
                          {"participantId": s, "puuid": p, cs.NAME_FIELD: f"Nobody {p}",
                           cs.TAG_FIELD: "TAG9", "teamId": 100 if s <= 5 else 200,
                           "championId": 900 + s, "championName": "Zorblaxion", "win": s <= 5}
                          for s, p in enumerate(players, start=1)]}}
    events = copy.deepcopy(PLAY if play is None else play)
    timeline = {"metadata": {"matchId": mid, "participants": players},
                "info": {"frameInterval": 60_000,
                         "participants": [{"participantId": s, "puuid": p}
                                          for s, p in enumerate(players, start=1)],
                         "frames": [{"timestamp": 0, "events": events[:4]},
                                    {"timestamp": 60_000, "events": [*events[4:], end]}]}}
    return match, timeline


def of(t: tr.Translated, kind: EventType) -> list[Any]:
    return [e for e in t.events if e.event_type is kind]


def test_a_match_becomes_our_five_events() -> None:
    t = tr.translate(*make(), SECRET)
    assert Counter(e.event_type.value for e in t.events) == {
        "match_start": 1, "champion_pick": 10, "kill": 3, "item_purchase": 5, "match_end": 1}
    assert [e.match_seq for e in t.events] == list(range(1, 21))
    assert [e.event_time for e in t.events] == sorted(e.event_time for e in t.events)
    assert t.events[0].event_type is EventType.MATCH_START
    assert {e.event_type for e in t.events[1:11]} == {EventType.CHAMPION_PICK}
    assert {(e.patch_version, e.region, e.schema_version) for e in t.events} == {("77.4", "SEA", 2)}
    assert len({e.match_id for e in t.events}) == 1 and re.fullmatch(r"rm_[0-9a-f]{24}",
                                                                      t.events[0].match_id)
    begin = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=START)
    end = t.events[-1]
    assert (end.event_type, end.winning_team, end.duration_s, end.event_time) == (
        EventType.MATCH_END, "blue", 1500, begin + timedelta(seconds=1500))
    picks = of(t, EventType.CHAMPION_PICK)
    assert {(p.player_id, p.champion_id, p.team) for p in picks} == {
        (f"p_{s:06d}", f"ch_{900 + s}", "blue" if s <= 5 else "red") for s in range(1, 11)}


def test_kills_say_how_many_helped_and_seat_0_is_no_player() -> None:
    t = tr.translate(*make(), SECRET)
    assert [(k.player_id, k.champion_id, k.victim_id, k.assists)
            for k in of(t, EventType.KILL)] == [
        ("p_000003", "ch_903", "p_000007", 2),
        (None, None, "p_000008", 0),               # no helper: the file leaves the field out
        ("p_000009", "ch_909", "p_000001", 0)]
    assert sorted((b.player_id or "-", b.item_id) for b in of(t, EventType.ITEM_PURCHASE)) == [
        ("-", "it_56"), ("p_000001", "it_55"), ("p_000001", "it_55"), ("p_000001", "it_55"),
        ("p_000002", "it_55")]
    assert {e.assists for e in t.events if e.event_type is not EventType.KILL} == {None}
    assert {b.gold for b in of(t, EventType.ITEM_PURCHASE)} == {None}      # never a guess


def test_equal_events_stay_two_events() -> None:
    t = tr.translate(*make(), SECRET)
    assert t.copies == 1 and len({e.event_id for e in t.events}) == len(t.events) == 20
    assert all(str(uuid.UUID(e.event_id)) == e.event_id for e in t.events)


@pytest.mark.parametrize("seed", range(5))
def test_another_order_in_the_file_gives_the_same_events(seed: int) -> None:
    """A second fetch may list events of the same moment, or the players, in another order."""
    match, timeline = make()
    before = tr.translate(match, timeline, SECRET)
    rng = random.Random(seed)
    match["info"]["participants"].reverse()
    everything = [e for f in timeline["info"]["frames"] for e in f["events"]]
    rng.shuffle(everything)
    timeline["info"]["frames"] = [{"events": everything[:7]}, {"events": everything[7:]}]
    assert tr.translate(match, timeline, SECRET).events == before.events


def test_another_key_gives_other_player_ids_and_the_same_events() -> None:
    """Players' ids are encrypted per key (slice R.0): they must not be in the fingerprint."""
    match, timeline = make()
    before = tr.translate(match, timeline, SECRET)
    for p in [*match["info"]["participants"], *timeline["info"]["participants"]]:
        p["puuid"] = "other-key-" + p["puuid"]
    assert tr.translate(match, timeline, SECRET).events == before.events


def test_one_event_more_changes_no_other_id() -> None:
    one = tr.translate(*make(), SECRET)
    two = tr.translate(*make(play=[*PLAY, buy(1000, 1)]), SECRET)       # a third equal purchase
    ids = [{e.event_id for e in t.events} for t in (one, two)]
    assert ids[0] < ids[1] and len(ids[1]) == 21 and two.copies == 2


def test_no_real_id_or_name_comes_through() -> None:
    match, timeline = make(123_456)
    text = "\n".join(e.to_json_bytes().decode()
                     for e in tr.translate(match, timeline, SECRET).events)
    raw = cs.Raw(matches={"XX9_123456": match}, timelines={"XX9_123456": timeline})
    ids = cs.collect_identifiers(raw)
    assert {"match_id", "game_id", "puuid", "player_name", "name_tag"} <= set(ids)
    assert cs.privacy_self_test({"t": text}, ids) == [] and cs.privacy_hits({"t": text}, ids) == {}
    assert "Zorblaxion" not in text


def test_the_code_of_a_match_needs_the_secret() -> None:
    a, b = (tr.translate(*make(), s).events for s in (SECRET, b"another"))
    assert a[0].match_id != b[0].match_id
    assert not {e.event_id for e in a} & {e.event_id for e in b}
    other = tr.translate(*make(1002), SECRET).events
    assert other[0].match_id != a[0].match_id
    assert not {e.event_id for e in a} & {e.event_id for e in other}


def test_what_the_quality_rules_say() -> None:
    """Only the missing price and seat 0. Everything else fits the rules and the Avro schema."""
    events = tr.translate(*make(), SECRET).events
    avro = Encoder({2: 7})
    for e in events:
        assert avro.encode(e)
        v = classify(e.to_json_bytes().decode(), topic="", partition=0, offset=0, ingest_time=None,
                     rules_version=3)
        no_player = e.event_type is EventType.KILL and e.player_id is None
        expect = ("missing_required_field",) if (
            no_player or e.event_type is EventType.ITEM_PURCHASE) else ()
        assert (v.reasons, v.flags) == (expect, ())
    c = tr.count([make()], SECRET)
    assert c.dead_letters == {"missing_required_field": 6}
    assert c.dead_letters_if_gold_may_be_missing == {"missing_required_field": 2}


def spoiled(what: str) -> tuple[dict[str, Any], dict[str, Any]]:
    match, timeline = make()
    about, line = match["info"], timeline["info"]
    last = line["frames"][1]["events"]
    if what == "the two files belong to different matches":
        timeline = make(1002)[1]
    elif what == "not ten players in seats 1 to 10":
        about["participants"].pop()
    elif what == "the two files have different players in the seats":
        a, b = line["participants"][:2]
        a["puuid"], b["puuid"] = b["puuid"], a["puuid"]
    elif what == "not two teams of five":
        about["participants"][0]["teamId"] = 200
    elif what == "unknown server":
        about["platformId"] = "SECRET-PLACE"
    elif what == "no patch":
        about["gameVersion"] = "SECRET-VERSION"
    elif what == "the start is not a whole number":
        about["gameStartTimestamp"] = "SECRET-TIME"
    elif what == "a time is not a whole number":
        last[0]["timestamp"] = -5
    elif what == "a seat is not between 0 and 10":
        last[0]["participantId"] = 11
    elif what == "an item is not a whole number":
        last[0]["itemId"] = True
    elif what == "the helpers of a kill are not a list":
        last[1]["assistingParticipantIds"] = "SECRET-HELPERS"
    elif what == "not exactly one end":
        last.pop()
    elif what == "no winner":
        last[-1]["winningTeam"] = 300
    elif what == "the two files have different winners":
        last[-1]["winningTeam"] = 200
    return match, timeline


REASONS = ["the two files belong to different matches", "not ten players in seats 1 to 10",
           "the two files have different players in the seats", "not two teams of five",
           "unknown server", "no patch", "the start is not a whole number",
           "a time is not a whole number", "a seat is not between 0 and 10",
           "an item is not a whole number", "the helpers of a kill are not a list",
           "not exactly one end", "no winner", "the two files have different winners"]


@pytest.mark.parametrize("why", REASONS)
def test_a_match_that_is_not_whole_is_refused_and_counted(why: str) -> None:
    with pytest.raises(tr.Refused) as error:
        tr.translate(*spoiled(why), SECRET)
    assert str(error.value) == why                       # and so without any value from the file
    c = tr.count([spoiled(why), make(1003)], SECRET)
    assert c.refused == {why: 1} and sum(c.messages.values()) == 20 and c.problems() == []


def test_the_counts_of_two_matches() -> None:
    c = tr.count([make(), make(1002)], SECRET)
    assert c.files == {"matches": 2, "timeline events": 24} and c.patches == {"77.4": 2}
    assert c.used == {KILL: 6, BUY: 10, END: 2}
    assert c.left_out == {UNDO: 2, "WARD_PLACED": 2, "NEVER_SEEN": 2}
    assert (sum(c.messages.values()), c.different_ids, c.copies) == (40, 40, 2)
    assert c.problems() == []


@pytest.mark.parametrize("spoil, wrong", [
    (lambda c: c.left_out.update(["x"]), "every timeline event"),
    (lambda c: c.messages.update(["kill"]), "messages = used events"),
    (lambda c: setattr(c, "different_ids", 39), "every message has an id"),
    (lambda c: c.refused.update(["x"]), "every match")])
def test_a_count_that_does_not_add_up_is_seen(spoil: Any, wrong: str) -> None:
    c = tr.count([make(), make(1002)], SECRET)
    spoil(c)
    assert any(p.startswith(wrong) for p in c.problems())


def folder(root: Path, *numbers: int) -> Path:
    for name in ("matches", "timelines"):
        (root / name).mkdir(parents=True)
    for n in numbers:
        for name, doc in zip(("matches", "timelines"), make(n), strict=True):
            (root / name / f"XX9_{n}.json").write_text(json.dumps(doc))
    return root


def test_the_command_prints_counts_and_nothing_else(tmp_path: Path, capsys: Any) -> None:
    raw = folder(tmp_path / "raw", 123_456, 123_457)
    files = sorted(p for p in tmp_path.rglob("*"))
    assert tr.main(["--raw", str(raw)]) == 0
    out = capsys.readouterr().out
    text, last = out.rsplit("}\n", 1)
    assert last == "all counts add up\n" and json.loads(text + "}")["different_ids"] == 40
    ids = cs.collect_identifiers(cs.load_raw(raw))
    assert cs.privacy_hits({"out": out}, ids) == {}
    assert sorted(p for p in tmp_path.rglob("*")) == files                 # it writes nothing


def test_the_command_refuses_to_print_a_real_name(tmp_path: Path, capsys: Any) -> None:
    raw = folder(tmp_path / "raw", 123_456)
    path = raw / "timelines" / "XX9_123456.json"
    doc = json.loads(path.read_text())
    doc["info"]["frames"][0]["events"].append({"type": "puuid-123456-0001", "timestamp": 1})
    path.write_text(json.dumps(doc))
    assert tr.main(["--raw", str(raw)]) == 1
    said = capsys.readouterr()
    assert said.out == "" and "puuid" not in said.err


def test_a_file_without_its_partner_and_an_unexpected_error(tmp_path: Path, capsys: Any,
                                                            monkeypatch: Any) -> None:
    raw = folder(tmp_path / "raw", 123_456, 123_457)
    (raw / "timelines" / "XX9_123457.json").write_text("{not json")
    assert tr.main(["--raw", str(raw)]) == 1
    assert "2 files without a readable partner" in capsys.readouterr().out
    assert tr.main(["--raw", str(tmp_path / "empty")]) == 2

    def broken() -> int:
        raise KeyError("puuid-123456-0001")
    monkeypatch.setattr(tr, "main", broken)
    assert tr.quiet_main() == 1 and "puuid" not in capsys.readouterr().err
