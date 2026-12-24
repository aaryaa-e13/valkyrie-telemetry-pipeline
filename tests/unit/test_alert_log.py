"""Alertmanager's receiver (Phase 8, slice 8.2), over real HTTP on a free port."""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer

import pytest

from monitoring.alert_log import handler

ALERT = {"status": "firing", "labels": {"alertname": "JobDown", "severity": "page"},
         "annotations": {"summary": "s"}, "startsAt": "2026-12-24T12:00:00Z",
         "endsAt": "0001-01-01T00:00:00Z"}


@pytest.fixture
def post(tmp_path):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler(tmp_path / "alerts.jsonl"))
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def send(body: bytes) -> int:
        try:
            url = f"http://127.0.0.1:{server.server_port}/"
            with urllib.request.urlopen(url, data=body, timeout=5) as answer:
                return answer.status
        except urllib.error.HTTPError as exc:
            return exc.code
    yield send
    server.shutdown()
    server.server_close()


def test_one_line_per_alert_and_change(post, tmp_path):
    over = ALERT | {"status": "resolved", "endsAt": "2026-12-24T12:03:00Z"}
    assert post(json.dumps({"alerts": [ALERT, ALERT]}).encode()) == 200
    assert post(json.dumps({"alerts": [over]}).encode()) == 200
    got = [json.loads(x) for x in (tmp_path / "alerts.jsonl").read_text().splitlines()]
    assert [(x["alert"], x["status"], x["ends_at"]) for x in got] == [
        ("JobDown", "firing", None), ("JobDown", "firing", None),
        ("JobDown", "resolved", "2026-12-24T12:03:00Z")]
    assert got[0]["labels"] == {"severity": "page"} and got[0]["received"].endswith("Z")


@pytest.mark.parametrize("body", [b"{", b"[]", b'{"alerts": [{}]}', b'{"alerts": [1]}'])
def test_nonsense_is_refused_and_leaves_nothing(post, tmp_path, body):
    assert post(body) == 400
    assert not (tmp_path / "alerts.jsonl").exists()


def test_a_file_that_cannot_be_written_makes_alertmanager_try_again(post, tmp_path):
    (tmp_path / "alerts.jsonl").mkdir()
    assert post(json.dumps({"alerts": [ALERT]}).encode()) == 500
