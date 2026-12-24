"""The compare step's differences, and what the pipeline refuses before it asks Postgres (D6.4)."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest

from tests import gold_corpus as gc
from warehouse.compare import MATCH_COLUMNS, STAT_COLUMNS, differences
from warehouse.pipeline import main, step

COLUMNS = ("id", "wins", "flags")
GOLD = [("a", 1, ["x", "y"]), ("b", 2, [])]


@pytest.mark.parametrize("marts, want", [
    (GOLD, []), (GOLD[::-1], []),
    ([("a", 1, ["y", "x"]), GOLD[1]], ["('a',) flags: gold ['x', 'y'], marts ['y', 'x']"]),
    ([("a", 2, ["x", "y"]), GOLD[1]], ["('a',) wins: gold 1, marts 2"]),
    ([("a", None, ["x", "y"]), GOLD[1]], ["('a',) wins: gold 1, marts None"]),
    (GOLD[:1], ["('b',): only in gold"]),
    ([*GOLD, ("c", 0, [])], ["('c',): only in the marts"]),
    ([*GOLD, GOLD[0]], ["1 doubled keys in the marts"])])
def test_every_kind_of_difference_is_found(marts: list[tuple[object, ...]], want: list[str]
                                           ) -> None:
    assert differences(COLUMNS, 1, GOLD, marts) == want


def test_nothing_compared_is_a_difference() -> None:
    assert differences(COLUMNS, 1, [], []) == ["gold has no rows: nothing was compared"]


def test_every_column_of_golds_tables_is_compared() -> None:
    assert (tuple(MATCH_COLUMNS), tuple(STAT_COLUMNS)) == (gc.MATCH_COLUMNS, gc.STAT_COLUMNS)


@pytest.mark.parametrize("argv, why", [
    (["rebuild"], "CONFIRM=1"), (["rebuild", "--confirm", "yes"], "CONFIRM=1"),
    (["build"], "LOAD_ID"), (["compare"], "LOAD_ID"), (["release"], "LOAD_ID")])
def test_refused_before_anything_is_touched(argv: list[str], why: str,
                                            capsys: pytest.CaptureFixture[str],
                                            monkeypatch: pytest.MonkeyPatch, tmp_path: Path
                                            ) -> None:
    monkeypatch.setenv("WAREHOUSE_PORT", "1")                  # nothing answers there
    assert main([*argv, "--lake", str(tmp_path)]) == 2
    said = json.loads(capsys.readouterr().out.split(" ", 1)[1])
    assert said["status"] == "refused" and why in said["why"]


def test_a_dbt_that_takes_too_long_is_a_failed_step_with_its_line() -> None:
    def hangs() -> dict[str, object]:
        raise subprocess.TimeoutExpired(["dbt", "build"], 600)

    lines: list[str] = []
    code, out = step("build", hangs, lines.append)
    assert (code, out["status"], len(lines)) == (1, "failed", 1) and "600" in out["why"]
