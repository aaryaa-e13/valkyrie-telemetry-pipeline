"""Alertmanager's receiver: one line per alert and change, in a file that people and tests can read.

    python -m monitoring.alert_log        (compose service `alert-log`, profile monitoring)

{"received": "...Z", "status": "firing", "alert": "JobDown", "labels": {...}, "starts_at": ...,
 "ends_at": ..., "summary": "..."}
"""

from __future__ import annotations

import json
import os
import signal
import threading
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

MAX_BYTES = 1_000_000
_one_at_a_time = threading.Lock()


def lines(message: dict[str, Any], received: str) -> list[dict[str, Any]]:
    """One entry per alert of a message. `ends_at` only when it is over: until then Alertmanager
    sends the year 1."""
    out = []
    for a in message["alerts"]:
        labels = dict(a["labels"])
        over = a["status"] == "resolved"
        out.append({"received": received, "status": a["status"], "alert": labels.pop("alertname"),
                    "labels": labels, "starts_at": a["startsAt"],
                    "ends_at": a["endsAt"] if over else None,
                    "summary": a.get("annotations", {}).get("summary", "")})
    return out


def handler(file: Path) -> type[BaseHTTPRequestHandler]:
    class Receiver(BaseHTTPRequestHandler):
        def do_GET(self) -> None:                                     # noqa: N802  health check
            self._answer(200)

        def do_POST(self) -> None:                                    # noqa: N802
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= MAX_BYTES:
                    raise ValueError(f"{size} bytes")
                now = datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
                new = lines(json.loads(self.rfile.read(size)), now)
            except (ValueError, KeyError, TypeError, AttributeError):
                self._answer(400)                                     # Alertmanager: do not retry
                return
            try:
                with _one_at_a_time, file.open("a", encoding="utf-8") as f:
                    f.write("".join(json.dumps(x, sort_keys=True) + "\n" for x in new))
            except OSError:
                self._answer(500)                                     # Alertmanager tries again
                return
            self._answer(200)

        def _answer(self, code: int) -> None:
            self.send_response(code)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, format: str, *args: Any) -> None:       # noqa: A002  no access log
            pass
    return Receiver


def main() -> int:
    file = Path(os.environ.get("ALERT_LOG", "/state/alerts.jsonl"))
    server = ThreadingHTTPServer(("", int(os.environ.get("ALERT_LOG_PORT", "9109"))), handler(file))
    signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=server.shutdown).start())
    server.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
