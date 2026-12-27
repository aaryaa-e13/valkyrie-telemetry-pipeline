"""Real matches -> the topic `real-matches` (slice R.2). No call to the matches' API.

    .venv/bin/python -m research.real_matches.send --raw realdata/raw \\
        --secret realdata/match_secret --manifests realdata/manifests --matches 5

The events of all chosen matches go out in the order of their time, as Avro version 2, with the
simulator's own sender. The manifest is the simulator's too, so verify can judge the run: the
events that the rules will refuse, and those that get a flag, are listed as "planned".

* **The rest later:** `--skip 5` sends all but the five oldest matches. Whatever of them happened
  before the newest event of the first five may count as late.
* **Only this topic.** The name is fixed here; the pipeline's own topic cannot be named.
* **The secret for the match codes** is read from a file. `--new-secret` makes it once, with random
  bytes, readable for its owner only. Another secret would give every match another code.
* **Nothing real leaves:** the manifest is searched for every real id and name before it is
  written, and what is printed are counts.

Exit codes: 0 sent and written, 1 something went wrong, 2 not started.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import sys
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from common.registry import Registry
from research.real_match_data.compare_schema import (
    collect_identifiers,
    load_raw,
    pair_stems,
)
from research.real_matches.check_private import found_in, not_caught, text_of_file
from research.real_matches.translate import EVENT_VERSION, RULES_VERSION, Translated, translate
from simulator.avro_codec import Encoder, numbers_from
from simulator.corrupt import DLQ, FLAG, BadEvent, Choice, Expected
from simulator.events import GameEvent
from simulator.manifest import build_manifest, write_manifest
from simulator.producer import DeliveryTracker, EventProducer
from streaming.oracle_gates import classify

TOPIC = "real-matches"
SECRET_BYTES = 32
KIND = "real_data"                    # the manifest's word for "the data is like that"


class NotStarted(Exception):
    """Nothing was sent. The text holds no value from the files."""


def secret_from(path: Path, new: bool = False) -> bytes:
    """The secret, as hex in a file of its own that only its owner can read."""
    if new:
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            raise NotStarted("there is a secret already; a new one would change every match "
                             "code") from None
        with os.fdopen(fd, "w", encoding="ascii") as f:
            f.write(secrets.token_hex(SECRET_BYTES) + "\n")
    try:
        if path.stat().st_mode & 0o077:
            raise NotStarted("the secret's file can be read by others: chmod 600")
        secret = bytes.fromhex(path.read_text(encoding="ascii"))
    except (OSError, ValueError):
        raise NotStarted("no secret, or not a readable one (--new-secret makes it)") from None
    if len(secret) != SECRET_BYTES:
        raise NotStarted("the secret has the wrong length")
    return secret


def choose(matches: Sequence[Translated], skip: int, how_many: int | None) -> list[GameEvent]:
    """The events of the chosen matches, sorted by time over all of them. The matches are counted
    from the oldest: leave out `skip`, then take `how_many` (None: all the others)."""
    oldest = sorted(matches, key=lambda m: (m.events[0].event_time, m.events[0].match_id))
    events = [e for m in oldest[skip:][:how_many] for e in m.events]
    return sorted(events, key=lambda e: (e.event_time, e.match_id, e.match_seq))


def planned(events: Sequence[GameEvent]) -> dict[str, BadEvent]:
    """What the job must do with each event that the rules refuse or flag."""
    out = {}
    for e in events:
        v = classify(e.to_json_bytes().decode(), topic="", partition=0, offset=0,
                     ingest_time=None, rules_version=RULES_VERSION)
        if v.reason_code is not None:
            expected = Expected(DLQ, v.reason_code, "id")
        elif len(v.flags) == 1:
            expected = Expected(FLAG, v.flags[0], None)
        elif v.flags:
            raise NotStarted("an event has two flags; a manifest can name only one")
        else:
            continue
        out[e.event_id] = BadEvent(e.event_id, e.match_id, e.event_type.value, Choice(KIND),
                                   e.event_id, expected, b"")
    return out


def manifest_of(events: list[GameEvent], bad: Mapping[str, BadEvent], tracker: DeliveryTracker,
                topic_id: str, number: int, now: datetime) -> dict[str, Any]:
    matches = len({e.match_id for e in events})
    m = build_manifest(
        run_id=f"{now:%Y%m%dT%H%M%SZ}_real{matches}", topic_id=topic_id,
        config={"topic": TOPIC, "message_format": "avro", "event_schema": EVENT_VERSION},
        start_time=events[0].event_time, events=events, delivered_ids=tracker.delivered_ids,
        failed_ids=tracker.failed_ids, partitions_by_match=tracker.partitions_by_match,
        offsets_by_partition=tracker.offsets_by_partition, bad=bad,
        bad_offsets=tracker.message_offsets, schema_number=number)
    m["bad_data"]["rules_version_expected"] = RULES_VERSION
    m["bad_data"]["enabled_kinds"] = [KIND]
    return m


def send(events: Sequence[GameEvent], producer: EventProducer, encoder: Encoder) -> None:
    for e in events:
        producer.send(e, value=encoder.encode(e))
    if producer.flush(60.0) or producer.tracker.failed_ids:
        raise RuntimeError("not every message arrived")


def run(args: argparse.Namespace) -> int:
    secret = secret_from(args.secret, args.new_secret)
    raw = load_raw(args.raw)
    stems = pair_stems(raw)
    if not stems:
        raise NotStarted("no match with both files")
    matches = [translate(raw.matches[s], raw.timelines[s], secret) for s in stems]
    events = choose(matches, args.skip, args.matches)
    if not events:
        raise NotStarted("no match is left")
    bad = planned(events)
    encoder = Encoder(numbers_from(Registry(args.registry), TOPIC, [EVENT_VERSION]))
    producer = EventProducer(args.bootstrap, TOPIC, "real-matches-sender")
    producer.check_topic()
    producer.tracker.offsets_for = frozenset(bad)
    topic_id = producer.topic_id()
    send(events, producer, encoder)
    m = manifest_of(events, bad, producer.tracker, topic_id,
                    encoder.numbers[EVENT_VERSION], datetime.now(UTC))
    ids = collect_identifiers(raw)
    if not_caught(ids) or found_in(text_of_file(json.dumps(m)), ids):
        print("the privacy check failed: no manifest is written", file=sys.stderr)
        return 1
    path = write_manifest(m, args.manifests)
    print(json.dumps({
        "manifest": path.name, "matches": m["totals"]["matches"],
        "messages": m["totals"]["messages_delivered"],
        "events": dict(sorted(Counter(e.event_type.value for e in events).items())),
        "dead letters expected": m["bad_data"]["expected_rejections"],
        "flags expected": m["bad_data"]["expected_flags"]}))
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Send translated matches; print counts only.")
    p.add_argument("--raw", type=Path, required=True, help="folder with matches/ and timelines/")
    p.add_argument("--secret", type=Path, required=True)
    p.add_argument("--new-secret", action="store_true", help="make the secret's file first")
    p.add_argument("--matches", type=int, default=None,
                   help="only N, the oldest first (default: all)")
    p.add_argument("--skip", type=int, default=0, help="leave out the N oldest: they were sent")
    p.add_argument("--manifests", type=Path, required=True)
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--registry", default="http://127.0.0.1:8081")
    args = p.parse_args(argv)
    if args.skip < 0 or (args.matches is not None and args.matches < 1):
        p.error("--skip and --matches count matches")
    try:
        return run(args)
    except NotStarted as why:
        print(f"not started: {why}", file=sys.stderr)
        return 2
    except Exception as why:             # its text could hold a value from the files
        print(f"unexpected {type(why).__name__}; nothing more is shown", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
