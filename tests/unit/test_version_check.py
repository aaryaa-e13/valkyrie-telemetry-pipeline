"""The check of old versions, its parts without Spark (10b.0, D10.5). With Spark:
tests/spark/test_version_check.py."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from common import delta_log as dl
from e2e import docker_ops
from streaming import version_check as vc


def add(path: str, rows: int | None, dv: tuple[str, int] | None = None) -> dict[str, Any]:
    a: dict[str, Any] = {"path": path, "stats": "" if rows is None else
                         json.dumps({"numRecords": rows})}
    if dv:
        a["deletionVector"] = {"storageType": "u", "pathOrInlineDv": dv[0], "cardinality": dv[1]}
    return {"add": a}


def remove(path: str, dv: str | None = None) -> dict[str, Any]:
    r: dict[str, Any] = {"path": path}
    if dv:
        r["deletionVector"] = {"storageType": "u", "pathOrInlineDv": dv}
    return {"remove": r}


LOG = [(0, [add("d=1/a", 3), add("b%20c", 2)]),
       (1, [{"commitInfo": {}}]),
       (2, [remove("d=1/a"), add("d=1/a", 3, ("v1", 1))]),       # one row deleted
       (3, [remove("d=1/a", "v1"), remove("b%20c"), add("e", 4)]),
       (4, [add("no_number", None)])]


def test_states_say_what_reconcile_says_at_every_version() -> None:
    seen = {v: (sum(live.values()), len(live)) for v, live in dl.states(LOG)}
    for v in range(5):
        r = dl.reconcile(LOG[: v + 1])
        assert seen[v] == (r["records"], r["live_files"]), v
    assert [n for n, _ in seen.values()] == [5, 5, 4, 4, 4]


def test_paths_are_names_on_the_disk() -> None:
    _, live = next(dl.states(LOG))
    assert {k.path for k in live} == {"d=1/a", "b c"}


def wrong(**change: vc.Rows) -> dict[int, dict[str, Any]]:
    rows: dict[str, vc.Rows] = {"d=1/a": 3, "b c": 2, "e": 4, "no_number": 0}
    names = {"a": "d=1/a", "b": "b c", "e": "e", "n": "no_number"}
    rows.update({names[k]: v for k, v in change.items()})
    return {r["version"]: r for r in vc.problems_by_version(dl.states(LOG), rows)}


def test_a_whole_table_has_no_problem() -> None:
    assert wrong() == {}


def test_a_lost_row_is_found_in_every_version_that_has_the_file() -> None:
    found = wrong(a=2)
    assert list(found) == [0, 1, 2]
    assert found[0] == {"version": 0, "spark": 4, "log": 5, "files": ["d=1/a"]}
    assert (found[2]["spark"], found[2]["log"]) == (3, 4)           # with the deleted row


def test_a_file_that_does_not_read_is_named() -> None:
    found = wrong(b="FileNotFoundError: the file is gone")
    assert list(found) == [0, 1, 2] and found[2]["spark"].startswith("FileNotFoundError")


def test_two_faults_that_add_up_to_nothing_are_found() -> None:
    """The old check compared sums only."""
    assert list(wrong(a=4, b=1)) == [0, 1, 2]


def test_a_file_without_a_number_in_the_log_must_be_empty() -> None:
    assert list(wrong(n=5)) == [4]


@pytest.mark.parametrize(("checkpoints", "newest", "parts"), [
    ([], 0, [range(0, 1)]), ([], 7, [range(0, 8)]),
    ([10, 20], 24, [range(0, 10), range(10, 20), range(20, 25)]),
    ([10], 10, [range(0, 10), range(10, 11)]), ([0], 3, [range(0, 4)])])
def test_every_version_belongs_to_one_checkpoint(
        checkpoints: list[int], newest: int, parts: list[range]) -> None:
    assert vc.stretches(checkpoints, newest) == parts
    assert [v for p in parts for v in p] == list(range(newest + 1))


def test_checkpoints_are_found_in_all_their_forms(tmp_path: Path) -> None:
    log = tmp_path / "_delta_log"
    log.mkdir()
    for name in (f"{10:020d}.checkpoint.parquet",
                 f"{20:020d}.checkpoint.0000000001.0000000002.parquet",
                 f"{20:020d}.checkpoint.0000000002.0000000002.parquet", f"{11:020d}.json",
                 f".{10:020d}.checkpoint.parquet.crc", "_last_checkpoint",
                 f"{30:020d}.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.parquet"):
        (log / name).write_text("")
    assert vc.checkpoints(str(tmp_path)) == [10, 20, 30]


def test_the_wrapper_stops_only_its_own_container(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[list[str]] = []

    def run(cmd: Any, *, timeout: float, stream: bool = False) -> docker_ops.Result:
        calls.append(list(cmd))
        asked = sum(c[:3] == ["docker", "ps", "-aq"] for c in calls)
        return docker_ops.Result(0, "c1\n" if cmd[1] == "ps" and asked == 1 else "", "")

    monkeypatch.setattr(docker_ops, "run", run)
    docker_ops.run_maintenance_job("check-versions", ["silver"], "/data/lake", "mt-1", 168)
    assert "valkyrie.maintenance.token=mt-1" in calls[0]
    assert docker_ops.stop_maintenance_job("mt-1") is True
    assert calls[1][-1] == "label=valkyrie.maintenance.token=mt-1"
    assert [c[1] for c in calls[2:]] == ["stop", "rm", "ps"] and calls[2][-1] == "c1"
