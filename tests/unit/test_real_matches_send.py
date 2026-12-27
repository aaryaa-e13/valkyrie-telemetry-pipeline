"""Unit tests for research/real_matches/send.py. Every match, player and number here is invented,
and this file holds no studio or game name. No Kafka, no registry."""

from __future__ import annotations

import argparse
import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from common.manifest_reader import load_manifest
from research.real_matches import send as sd
from research.real_matches.translate import translate
from simulator.avro_codec import Encoder
from simulator.events import GameEvent
from simulator.producer import DeliveryTracker
from tests.unit.test_real_matches_translate import SECRET, START, make

TOPIC_ID = "AAAAAAAAAAAAAAAAAAAAAQ"


class Message:
    def __init__(self, partition: int, offset: int) -> None:
        self._at = (partition, offset)

    def partition(self) -> int:
        return self._at[0]

    def offset(self) -> int:
        return self._at[1]


class FakeProducer:
    """Accepts everything; `lose` = this many messages never arrive."""

    def __init__(self, *_: Any, lose: int = 0) -> None:
        self.tracker, self.sent, self.lose = DeliveryTracker(), [], lose

    def check_topic(self) -> int:
        return 1

    def topic_id(self) -> str:
        return TOPIC_ID

    def send(self, event: GameEvent, value: bytes) -> None:
        self.tracker.on_delivery(event.event_id, event.match_id, None,
                                 Message(0, len(self.sent)))      # type: ignore[arg-type]
        self.sent.append((event, value))

    def flush(self, _: float) -> int:
        return self.lose


def files(tmp_path: Path, *starts: int) -> Path:
    """Whole matches that begin at these minutes, as the two files of each."""
    raw = tmp_path / "raw"
    for part in ("matches", "timelines"):
        (raw / part).mkdir(parents=True)
    for i, minute in enumerate(starts):
        match, timeline = make(5001 + i)
        match["info"]["gameStartTimestamp"] = START + minute * 60_000
        name = f"{match['metadata']['matchId']}.json"
        (raw / "matches" / name).write_text(json.dumps(match))
        (raw / "timelines" / name).write_text(json.dumps(timeline))
    return raw


@pytest.fixture
def ready(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> argparse.Namespace:
    producer = FakeProducer()
    monkeypatch.setattr(sd, "EventProducer", lambda *a: producer)
    monkeypatch.setattr(sd, "numbers_from", lambda *a: {2: 7})
    return argparse.Namespace(
        raw=files(tmp_path, 90, 0, 10), secret=tmp_path / "secret", new_secret=True, matches=None,
        skip=0, manifests=tmp_path / "manifests", bootstrap="", registry="", producer=producer)


def test_all_matches_go_out_in_the_order_of_their_time(ready: argparse.Namespace,
                                                       capsys: pytest.CaptureFixture[str]) -> None:
    assert sd.run(ready) == 0
    events = [e for e, _ in ready.producer.sent]
    assert len({e.match_id for e in events}) == 3
    assert [e.event_time for e in events] == sorted(e.event_time for e in events)
    # Two matches run at the same time, so their events are mixed.
    codes = [e.match_id for e in events]
    assert sum(a != b for a, b in zip(codes, codes[1:], strict=False)) > 2
    assert ready.producer.sent[0][1] == Encoder({2: 7}).encode(events[0])
    said = json.loads(capsys.readouterr().out)
    assert (said["matches"], said["messages"]) == (3, len(events))


def test_the_manifest_names_what_the_rules_do(ready: argparse.Namespace) -> None:
    assert sd.run(ready) == 0
    path = next(ready.manifests.glob("*.json"))
    m = load_manifest(path)
    assert m.bad_data is not None and m.bad_data.bad_events is not None and m.wire is not None
    # In each match: five purchases, one of them by nobody, and one kill by nobody.
    assert m.bad_data.expected_rejections == {"missing_required_field": 6}
    assert m.bad_data.expected_flags == {"price_unknown": 12}
    assert m.bad_data.rules_version_expected == 4
    assert {e.expected_key_kind for e in m.bad_data.dlq_events()} == {"id"}
    assert (m.topic, m.wire.schema_version, m.messages_delivered) == (
        "real-matches", 2, len(ready.producer.sent))
    for b in m.bad_data.bad_events.values():
        event = ready.producer.sent[b.kafka_offset][0]
        assert event.event_id == b.event_id
    text = path.read_text()
    assert "puuid-" not in text and "XX9_" not in text and "Nobody" not in text


def test_only_the_oldest(ready: argparse.Namespace) -> None:
    ready.matches = 2
    assert sd.run(ready) == 0
    first = min(e.event_time for e, _ in ready.producer.sent)
    starts = {e.event_time for e, _ in ready.producer.sent if e.event_type.value == "match_start"}
    assert sorted((s - first).total_seconds() / 60 for s in starts) == [0, 10]


def test_first_some_then_the_others_is_every_event_once(ready: argparse.Namespace) -> None:
    ready.matches = 1
    assert sd.run(ready) == 0
    first = len(ready.producer.sent)
    ready.matches, ready.skip, ready.new_secret = None, 1, False
    ready.producer.tracker = DeliveryTracker()
    ready.manifests = ready.manifests.with_name("later")
    assert sd.run(ready) == 0
    ids = [e.event_id for e, _ in ready.producer.sent]
    assert len(ids) == len(set(ids)) == 3 * first
    ready.skip = 3
    with pytest.raises(sd.NotStarted, match="no match is left"):
        sd.run(ready)


def test_a_real_id_in_the_manifest_stops_it(ready: argparse.Namespace,
                                            monkeypatch: pytest.MonkeyPatch,
                                            capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(sd, "translate", lambda match, timeline, secret: _leaky(
        translate(match, timeline, secret), match["metadata"]["matchId"]))
    assert sd.run(ready) == 1
    assert not ready.manifests.exists()
    out = capsys.readouterr()
    assert out.out == "" and "privacy" in out.err and "XX9_" not in out.err


def _leaky(t: Any, real_id: str) -> Any:
    t.events[0] = replace(t.events[0], match_id=real_id)
    return t


def test_a_lost_message_writes_no_manifest(ready: argparse.Namespace) -> None:
    ready.producer.lose = 1
    with pytest.raises(RuntimeError):
        sd.run(ready)
    assert not ready.manifests.exists()


def test_the_secret_stays_the_same_and_is_only_ours(tmp_path: Path) -> None:
    path = tmp_path / "secret"
    with pytest.raises(sd.NotStarted, match="no secret"):
        sd.secret_from(path)
    first = sd.secret_from(path, new=True)
    assert len(first) == 32 and path.stat().st_mode & 0o777 == 0o600
    assert sd.secret_from(path) == first
    with pytest.raises(sd.NotStarted, match="already"):
        sd.secret_from(path, new=True)
    path.chmod(0o644)
    with pytest.raises(sd.NotStarted, match="others"):
        sd.secret_from(path)
    path.chmod(0o600)
    path.write_text("abcd")
    with pytest.raises(sd.NotStarted, match="length"):
        sd.secret_from(path)


def test_an_error_shows_only_its_kind(monkeypatch: pytest.MonkeyPatch,
                                      capsys: pytest.CaptureFixture[str]) -> None:
    def boom(_: Any) -> int:
        raise ValueError("XX9_5001 is in this text")

    monkeypatch.setattr(sd, "run", boom)
    args = ["--raw", "r", "--secret", "s", "--manifests", "m"]
    assert sd.main(args) == 1
    err = capsys.readouterr().err
    assert "ValueError" in err and "XX9" not in err


def test_the_pipelines_own_topic_cannot_be_named() -> None:
    assert sd.TOPIC == "real-matches"
    with pytest.raises(SystemExit):
        sd.main(["--raw", "r", "--secret", "s", "--manifests", "m", "--topic", "game-events"])
    assert SECRET
