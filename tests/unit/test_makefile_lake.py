"""LAKE in the Makefile: the warehouse and the maintenance commands both read it (D3.11, D6.4)."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
MAINTENANCE = ("optimize", "vacuum-dry", "vacuum", "log-protect", "log-check")
WAREHOUSE = ("warehouse", "warehouse-load", "warehouse-build", "warehouse-rebuild")


def lakes(target: str, *variables: str) -> list[str]:
    """Every --lake that make would pass on. Settings of an outer make would come through."""
    env = {k: v for k, v in os.environ.items()
           if k not in ("MAKEFLAGS", "MFLAGS", "MAKELEVEL", "LAKE")}
    words = subprocess.run(
        ["make", "-n", "--no-print-directory", target, "CONFIRM=1", "APPROVED=x", "TABLES=silver",
         *variables], cwd=ROOT, capture_output=True, text=True, check=True, env=env).stdout.split()
    return [words[i + 1] for i, w in enumerate(words) if w == "--lake"]


@pytest.mark.parametrize("target", MAINTENANCE)
def test_maintenance_without_a_lake_means_the_live_lake(target: str) -> None:
    """Its wrapper takes every --lake for a copy, and refuses the live one."""
    assert lakes(target) == []
    assert lakes(target, "LAKE=data/scratch/x/lake") == ["data/scratch/x/lake"]


@pytest.mark.parametrize("target", WAREHOUSE)
def test_the_warehouse_reads_the_live_lake_or_the_one_it_is_given(target: str) -> None:
    assert lakes(target) == ["data/lake"]
    assert lakes(target, "LAKE=data/scratch/x/lake") == ["data/scratch/x/lake"]
