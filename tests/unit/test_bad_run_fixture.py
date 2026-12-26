"""tests/fixtures/bad_run.json is exactly what the real simulator code builds today."""

from __future__ import annotations

import pytest

from common.manifest_reader import parse_manifest
from tests.fixtures import build_bad_run as b


def test_the_checked_in_fixture_matches_the_code() -> None:
    assert b.PATH.read_text(encoding="utf-8") == b.dumps(b.build()), (
        "regenerate: .venv/bin/python -m tests.fixtures.build_bad_run")


def test_the_fixture_covers_every_gate_and_reads() -> None:
    import json

    data = json.loads(b.PATH.read_text(encoding="utf-8"))
    m = parse_manifest(data["manifest"])
    assert m.version == 8 and m.bad_data is not None and m.bad_data.bad_events is not None
    assert m.messages_delivered == m.events_delivered and m.bad_copies is None   # v5, no copies
    kinds = {x["bad_kind"] for x in data["messages"] if x["bad_kind"]}
    assert {"epoch_time", "future_time", "malformed_json"} <= kinds
    assert len(m.bad_data.bad_events) == len(
        [x for x in data["messages"] if x["bad_kind"]])


def test_the_settings_of_this_laptop_do_not_change_it(monkeypatch: pytest.MonkeyPatch) -> None:
    before = b.dumps(b.build())
    monkeypatch.setenv("SIM_EVENT_SCHEMA", "2")       # as `make` does it when .env says so
    monkeypatch.setenv("SIM_SEED", "1")
    assert b.dumps(b.build()) == before
