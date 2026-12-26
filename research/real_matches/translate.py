"""Real matches -> our five events (backfill of real matches, slice R.1).

Reads the two files per match that `research/real_match_data/fetch_matches.py` saved, the summary
and the timeline, and makes the simulator's own `GameEvent` (event version 2) from them. No network
and no Kafka. The command prints counts only:

    .venv/bin/python -m research.real_matches.translate --raw realdata/raw

* **Players:** only the seat in the match, 1 to 10 ("p_000001"). Seat 0 means "no player" and
  becomes None. The quality rules refuse such an event; nothing is hidden or repaired here.
* **Match id:** a code made with a secret. The real id is a running number: a plain hash of it could
  be undone by trying every number.
* **event_id:** a fingerprint of the content plus "copy 1, 2, 3" of equal events. The position is
  not in it, because nobody promises the same order in a second fetch. For the same reason
  `match_seq` follows time and content, not the order in the file.
* **gold:** the data has no price for a purchase. It stays None: never a guess.
* **Everything else in a timeline** (wards, levels, monsters, ...) is counted and left out.

A match that is not whole (another number of players, two files that do not belong together, no
end) is refused as a whole. No error text holds a value from the files.

Exit codes: 0 all counts add up, 1 they do not, or the privacy check found something, 2 no files.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import re
import secrets
import sys
import uuid
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from research.real_match_data.compare_schema import (
    collect_identifiers,
    events_of,
    info,
    load_raw,
    metadata,
    pair_stems,
    participants,
    privacy_hits,
    privacy_self_test,
)
from simulator.avro_codec import Encoder
from simulator.events import EventType, GameEvent
from streaming.oracle_gates import classify

NAMESPACE = uuid.UUID("0c0f1c0e-52a4-4a52-9d0b-6a7b1f6f5e21")
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
EVENT_VERSION = 2                         # kills have `assists`
RULES_VERSION = 3
SEATS = range(1, 11)
TEAMS = {100: "blue", 200: "red"}
REGIONS = {"EUW1": "EUW", "NA1": "NA", "KR": "KR", "BR1": "BR", "SG2": "SEA"}
PATCH = re.compile(r"([0-9]+\.[0-9]+)\.")
USED = {"CHAMPION_KILL": EventType.KILL, "ITEM_PURCHASED": EventType.ITEM_PURCHASE,
        "GAME_END": EventType.MATCH_END}
# Events of the same millisecond: first the start, then the picks, and the end last.
RANK = {EventType.MATCH_START: 0, EventType.CHAMPION_PICK: 1, EventType.MATCH_END: 3}


class Refused(Exception):
    """This match cannot be translated. The text says why, without any value from the files."""


@dataclass(frozen=True)
class Translated:
    """One match. `events` are in the order of `match_seq`, which starts at 1 and has no gaps."""

    events: list[GameEvent]
    patch: str
    read: Counter[str]                     # every timeline event, by its real type
    copies: int                            # events that are copy 2 or higher of an equal one


def match_code(secret: bytes, match_id: str) -> str:
    return "rm_" + hmac.new(secret, match_id.encode(), hashlib.sha256).hexdigest()[:24]


def player(seat: int) -> str | None:
    return f"p_{seat:06d}" if seat else None


def number(value: Any, what: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise Refused(f"{what} is not a whole number")
    return value


def seat_of(value: Any) -> int:
    seat = number(value, "a seat")
    if seat and seat not in SEATS:
        raise Refused("a seat is not between 0 and 10")
    return seat


def check_seats(match: Any, timeline: Any) -> dict[int, dict[str, Any]]:
    """seat -> its player's summary. Both files must have the same player in the same seat."""
    seats = {seat_of(p.get("participantId")): p for p in participants(match)}
    if sorted(seats) != list(SEATS) or len(participants(match)) != len(SEATS):
        raise Refused("not ten players in seats 1 to 10")
    if ({s: p.get("puuid") for s, p in seats.items()}
            != {seat_of(p.get("participantId")): p.get("puuid") for p in participants(timeline)}):
        raise Refused("the two files have different players in the seats")
    if dict(Counter(p.get("teamId") for p in seats.values())) != dict.fromkeys(TEAMS, 5):
        raise Refused("not two teams of five")
    return seats


def translate(match: Any, timeline: Any, secret: bytes) -> Translated:
    about = info(match)
    real_id = metadata(match).get("matchId")
    if not isinstance(real_id, str) or real_id != metadata(timeline).get("matchId"):
        raise Refused("the two files belong to different matches")
    seats = check_seats(match, timeline)
    region = REGIONS.get(str(about.get("platformId")))
    patch = PATCH.match(str(about.get("gameVersion")))
    if region is None or patch is None:
        raise Refused("unknown server" if region is None else "no patch")
    start = EPOCH + timedelta(milliseconds=number(about.get("gameStartTimestamp"), "the start"))
    champion = {s: f"ch_{number(p.get('championId'), 'a champion')}" for s, p in seats.items()}
    code = match_code(secret, real_id)

    found: list[tuple[EventType, datetime, dict[str, Any]]] = [
        (EventType.MATCH_START, start, {})]
    # The draft is not in the data: a pick gets the time of the start.
    found += [(EventType.CHAMPION_PICK, start,
               {"player_id": player(s), "champion_id": champion[s], "team": TEAMS[p["teamId"]]})
              for s, p in seats.items()]
    read: Counter[str] = Counter()
    for _, _, e in events_of(timeline):
        read[str(e.get("type"))] += 1
        kind = USED.get(str(e.get("type")))
        if kind is None:
            continue
        at = start + timedelta(milliseconds=number(e.get("timestamp"), "a time"))
        found.append((kind, at, fields_of(kind, e, about, champion)))
    ends = [f for kind, _, f in found if kind is EventType.MATCH_END]
    if len(ends) != 1:
        raise Refused("not exactly one end")
    winners = {TEAMS[p["teamId"]] for p in seats.values() if p.get("win") is True}
    if winners != {ends[0]["winning_team"]}:
        raise Refused("the two files have different winners")

    # Equal events get numbers. Which of them comes first does not matter: they are equal.
    seen: Counter[str] = Counter()
    ready = []
    for kind, at, fields in found:
        content = json.dumps([code, kind.value, (at - EPOCH) // timedelta(milliseconds=1), fields],
                             sort_keys=True)
        seen[content] += 1
        ready.append((at, RANK.get(kind, 2),
                      str(uuid.uuid5(NAMESPACE, f"{content}#{seen[content]}")), kind, fields))
    ready.sort(key=lambda r: r[:3])
    events = [GameEvent(event_id=event_id, event_type=kind, event_time=at, match_id=code,
                        match_seq=n, patch_version=patch[1], region=region,
                        schema_version=EVENT_VERSION, **fields)
              for n, (at, _, event_id, kind, fields) in enumerate(ready, start=1)]
    return Translated(events, patch[1], read, sum(n - 1 for n in seen.values()))


def fields_of(kind: EventType, e: Mapping[str, Any], about: Mapping[str, Any],
              champion: Mapping[int, str]) -> dict[str, Any]:
    if kind is EventType.KILL:
        killer, helpers = seat_of(e.get("killerId")), e.get("assistingParticipantIds", [])
        if not isinstance(helpers, list):
            raise Refused("the helpers of a kill are not a list")
        return {"player_id": player(killer), "champion_id": champion.get(killer),
                "victim_id": player(seat_of(e.get("victimId"))),
                "assists": len(helpers)}          # the field is not there when nobody helped
    if kind is EventType.ITEM_PURCHASE:
        buyer = seat_of(e.get("participantId"))
        return {"player_id": player(buyer), "champion_id": champion.get(buyer),
                "item_id": f"it_{number(e.get('itemId'), 'an item')}"}
    winner = TEAMS.get(e["winningTeam"]) if isinstance(e.get("winningTeam"), int) else None
    if winner is None:
        raise Refused("no winner")
    return {"winning_team": winner, "duration_s": number(about.get("gameDuration"), "the length")}


# --- the counts of a whole folder ------------------------------------------------------------


@dataclass
class Counts:
    files: Counter[str] = field(default_factory=Counter)
    refused: Counter[str] = field(default_factory=Counter)
    patches: Counter[str] = field(default_factory=Counter)
    used: Counter[str] = field(default_factory=Counter)
    left_out: Counter[str] = field(default_factory=Counter)
    in_refused_matches: int = 0
    messages: Counter[str] = field(default_factory=Counter)
    copies: int = 0
    different_ids: int = 0
    dead_letters: Counter[str] = field(default_factory=Counter)
    dead_letters_if_gold_may_be_missing: Counter[str] = field(default_factory=Counter)

    def problems(self) -> list[str]:
        """Empty if every timeline event and every message is accounted for."""
        read, used = self.files["timeline events"], sum(self.used.values())
        matches, messages = sum(self.patches.values()), sum(self.messages.values())
        checks = {
            "every match is translated or refused":
                self.files["matches"] == matches + sum(self.refused.values()),
            "every timeline event is used, left out or in a refused match":
                read == used + sum(self.left_out.values()) + self.in_refused_matches,
            "messages = used events + a start and ten picks per match":
                messages == used + matches * (1 + len(SEATS)),
            "every message has an id of its own": messages == self.different_ids}
        return [name for name, holds in checks.items() if not holds]


def refused_by_the_rules(events: Iterable[GameEvent]) -> Counter[str]:
    """What the job will send to the dead letters, by verify's own copy of the rules."""
    reasons = (classify(e.to_json_bytes().decode(), topic="", partition=0, offset=0,
                        ingest_time=None, rules_version=RULES_VERSION).reason_code for e in events)
    return Counter(r for r in reasons if r)


def count(pairs: Iterable[tuple[Any, Any]], secret: bytes) -> Counts:
    out, ids = Counts(), set[str]()
    avro = Encoder({EVENT_VERSION: 1})
    for match, timeline in pairs:
        out.files["matches"] += 1
        n = len(events_of(timeline))
        out.files["timeline events"] += n
        try:
            t = translate(match, timeline, secret)
        except Refused as why:
            out.refused[str(why)] += 1
            out.in_refused_matches += n
            continue
        for e in t.events:
            avro.payload(e)                       # raises if it does not fit the Avro schema
        out.patches[t.patch] += 1
        out.used.update({k: v for k, v in t.read.items() if k in USED})
        out.left_out.update({k: v for k, v in t.read.items() if k not in USED})
        out.messages.update(e.event_type.value for e in t.events)
        out.copies += t.copies
        ids.update(e.event_id for e in t.events)
        out.dead_letters += refused_by_the_rules(t.events)
        out.dead_letters_if_gold_may_be_missing += refused_by_the_rules(
            replace(e, gold=1) if e.event_type is EventType.ITEM_PURCHASE else e
            for e in t.events)
    out.different_ids = len(ids)
    return out


def as_text(counts: Counts) -> str:
    return json.dumps({k: dict(sorted(v.items())) if isinstance(v, Counter) else v
                       for k, v in vars(counts).items()}, indent=2)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Translate the local files; print counts only.")
    parser.add_argument("--raw", type=Path, required=True,
                        help="folder with matches/ and timelines/")
    args = parser.parse_args(argv)
    raw = load_raw(args.raw)
    pairs = [(raw.matches[s], raw.timelines[s]) for s in pair_stems(raw)]
    if not pairs:
        print("no match with both files", file=sys.stderr)
        return 2
    # Counts do not depend on the secret, so each run takes a new one.
    counts = count(pairs, secrets.token_bytes(32))
    text, ids = as_text(counts), collect_identifiers(raw)
    if privacy_self_test({"counts": text}, ids) or privacy_hits({"counts": text}, ids):
        print("the privacy check failed: nothing is printed", file=sys.stderr)
        return 1
    print(text)
    alone = raw.match_files + raw.timeline_files - 2 * len(pairs)
    problems = counts.problems() + ([f"{alone} files without a readable partner"] if alone else [])
    print("\n".join(f"WRONG: {p}" for p in problems) if problems else "all counts add up")
    return 1 if problems else 0


def quiet_main() -> int:
    """The text of an unexpected error could hold a value from the files: only its kind is shown."""
    try:
        return main()
    except Exception as why:
        print(f"unexpected {type(why).__name__}; nothing more is shown, see the module's text",
              file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(quiet_main())
