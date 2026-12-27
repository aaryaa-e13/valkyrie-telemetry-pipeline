"""The workflow that puts dbt's page on GitHub Pages has the two rights that needs, and no more."""

from __future__ import annotations

import re
from pathlib import Path

import yaml

TEXT = (Path(__file__).resolve().parents[2] / ".github/workflows/pages.yml").read_text("utf-8")
FLOW = yaml.safe_load(TEXT)


def test_only_the_job_that_deploys_may_write_and_only_to_pages() -> None:
    assert FLOW["permissions"] == {"contents": "read"}
    rights = {name: job.get("permissions") for name, job in FLOW["jobs"].items()}
    assert rights == {"build": None, "deploy": {"pages": "write", "id-token": "write"}}
    # It runs no code of this repo: no checkout, no command.
    assert [set(step) & {"run"} for step in FLOW["jobs"]["deploy"]["steps"]] == [set()]


def test_no_secret_only_main_and_every_action_pinned() -> None:
    assert "secrets." not in TEXT
    assert FLOW[True] == {"push": {"branches": ["main"]}}      # YAML reads the key `on` as true
    uses = re.findall(r"uses: (\S+)", TEXT)
    assert uses and all(re.fullmatch(r"[\w./-]+@[0-9a-f]{40}", u) for u in uses)
