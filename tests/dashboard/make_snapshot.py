"""Writes dashboard/snapshot from generated matches, for a fresh clone and for CI (Phase 9).

    .venv-dashboard/bin/python -m tests.dashboard.make_snapshot

The live warehouse is not touched: this is the scratch warehouse of the page tests."""

from __future__ import annotations

import tempfile
from pathlib import Path

from dashboard.postgres import PostgresSource
from dashboard.snapshot import FOLDER, write
from tests.dashboard.warehouses import simulated

if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp, simulated(Path(tmp)) as db:
        print(write(PostgresSource(db), FOLDER, example=True)["release"])
