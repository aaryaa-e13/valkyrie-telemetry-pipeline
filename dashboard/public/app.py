"""The start file for a public page: the snapshot of simulated matches, and nothing else.

A hosting service starts it from the project's folder with

    streamlit run dashboard/public/app.py

That command, unlike `python -m streamlit`, does not put the project's folder on Python's path, so
this file does. It asks no environment variable: a page that anybody can open must not be turned
into one that reads a database. requirements.txt beside it has no database driver either."""

import sys
from pathlib import Path

ROOT = str(Path(__file__).resolve().parents[2])
if ROOT not in sys.path:                   # Streamlit runs this file again at every click
    sys.path.insert(0, ROOT)

from dashboard import show  # noqa: E402
from dashboard.snapshot import SnapshotSource  # noqa: E402

show.opener = SnapshotSource
show.menu()
