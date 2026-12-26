"""Unit tests for common.delta_log's append counter (hand-written _delta_log folders).

`reconcile` / `txn_actions` (moved from the slice 1 gate) are tested in
test_delta_compat_helpers.py; `read_commits`' refusal of an incomplete log is here.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from common.delta_log import (
    DeltaLogError,
    appended_between,
    current_version,
    latest_txn_in_commits,
    live_files_in_range,
    newest_checkpoint_files,
    read_commit,
    read_commits,
    table_id,
)
from streaming import log_protection


def _commit(table: Path, version: int, actions: list[dict[str, Any]]) -> None:
    log = table / "_delta_log"
    log.mkdir(parents=True, exist_ok=True)
    (log / f"{version:020d}.json").write_text("\n".join(json.dumps(a) for a in actions))


def _add(path: str, n: int | None, data_change: bool = True, **extra: Any) -> dict:
    add: dict[str, Any] = {"path": path, "dataChange": data_change, **extra}
    if n is not None:
        add["stats"] = json.dumps({"numRecords": n})
    return {"add": add}


def _txn(app: str, version: int) -> dict:
    return {"txn": {"appId": app, "version": version}}


def _table(tmp_path: Path) -> Path:
    t = tmp_path / "bronze"
    _commit(t, 0, [{"commitInfo": {}}, {"metaData": {}}])               # create, no rows
    _commit(t, 1, [{"commitInfo": {}}, _txn("q", 0), _add("a", 5), _add("b", 2)])
    _commit(t, 2, [{"commitInfo": {}}, _txn("q", 1), _add("c", 4)])
    return t


def test_current_version_and_missing_table(tmp_path: Path) -> None:
    t = _table(tmp_path)
    (t / "_delta_log" / "00000000000000000002.checkpoint.parquet").write_text("x")
    (t / "_delta_log" / "_last_checkpoint").write_text("{}")
    assert current_version(t) == 2
    assert current_version(tmp_path / "nope") is None
    (tmp_path / "empty" / "_delta_log").mkdir(parents=True)
    assert current_version(tmp_path / "empty") is None


def test_appended_between_counts_rows_files_and_txns(tmp_path: Path) -> None:
    t = _table(tmp_path)
    s = appended_between(t, 0, 2)
    assert (s.rows, s.files, s.commits) == (11, 3, 2)
    assert s.txns == [{"delta_version": 1, "appId": "q", "version": 0},
                      {"delta_version": 2, "appId": "q", "version": 1}]
    assert appended_between(t, 1, 2).rows == 4
    assert appended_between(t, -1, 2).rows == 11   # from version 0
    assert appended_between(t, 2, 2).as_dict() == {"v_before": 2, "v_after": 2, "rows": 0,
                                                   "files": 0, "commits": 0, "txns": []}


def test_optimize_rewrite_is_not_new_rows(tmp_path: Path) -> None:
    t = _table(tmp_path)
    _commit(t, 3, [{"commitInfo": {"operation": "OPTIMIZE"}},
                   {"remove": {"path": "a", "dataChange": False}},
                   {"remove": {"path": "b", "dataChange": False}},
                   _add("ab", 7, data_change=False)])
    assert appended_between(t, 2, 3).rows == 0


@pytest.mark.parametrize(("actions", "message"), [
    ([_add("x", None)], "add without numRecords"),
    ([{"remove": {"path": "a", "dataChange": True}}], "remove with dataChange=true"),
    ([{"remove": {"path": "a"}}], "remove with dataChange=true"),   # default is true
    ([_add("a", 5, deletionVector={"cardinality": 1})], "deletion vector"),
], ids=["no-stats", "remove", "remove-default", "deletion-vector"])
def test_appended_between_fails_loudly(tmp_path: Path, actions: list[dict],
                                       message: str) -> None:
    t = _table(tmp_path)
    _commit(t, 3, actions)
    with pytest.raises(DeltaLogError, match=message):
        appended_between(t, 2, 3)


def test_a_commit_is_cut_at_newlines_only(tmp_path: Path) -> None:
    """Delta writes the smallest and largest text of each file into its log as it is. splitlines()
    also cuts at these signs: one valid event stopped the job at every start (D5.7)."""
    odd = "m-2\x85\u2028\u2029\x7f"
    actions = [{"commitInfo": {}}, {"add": {"path": "a", "stats": json.dumps(
        {"numRecords": 1, "maxValues": {"match_id": odd}}, ensure_ascii=False)}}]
    t = tmp_path / "bronze"
    (t / "_delta_log").mkdir(parents=True)
    (t / "_delta_log" / f"{0:020d}.json").write_text(
        "\n".join(json.dumps(a, ensure_ascii=False) for a in actions) + "\n", encoding="utf-8")
    for read in (read_commit, log_protection.read_actions):
        assert read(t, 0) == actions
    assert appended_between(t, -1, 0).rows == 1


def test_gap_and_backwards_range_fail(tmp_path: Path) -> None:
    t = _table(tmp_path)
    _commit(t, 4, [_add("z", 1)])                   # version 3 is missing
    with pytest.raises(DeltaLogError, match="commit file missing"):
        appended_between(t, 2, 4)
    with pytest.raises(DeltaLogError, match="backwards"):
        appended_between(t, 2, 1)
    with pytest.raises(DeltaLogError):
        read_commit(t, 99)


# --- read_commits: every commit from version 0, or an error (Phase 4, D3.12 ruling) ------


def test_read_commits_clean_log(tmp_path: Path) -> None:
    t = _table(tmp_path)
    log = t / "_delta_log"
    (log / f"{2:020d}.checkpoint.parquet").write_text("x")      # none of these is a commit
    (log / "_last_checkpoint").write_text("{}")
    (log / f"{2:020d}.crc").write_text("{}")                      # Delta's version checksum
    (log / f".{2:020d}.json.crc").write_text("{}")                # the local file system's
    (log / f".{3:020d}.json.0a1b.tmp").write_text("{}")          # a commit being written
    (log / "_staged_commits").mkdir()
    (log / "_staged_commits" / f"{3:020d}.uuid.json").write_text("{}")
    commits = read_commits(t)
    assert [v for v, _ in commits] == [0, 1, 2]
    assert commits[2][1] == [{"commitInfo": {}}, _txn("q", 1), _add("c", 4)]
    assert read_commits(str(t)) == commits                        # a str path works too


def test_read_commits_refuses_a_log_without_commit_0(tmp_path: Path) -> None:
    t = _table(tmp_path)
    (t / "_delta_log" / f"{2:020d}.checkpoint.parquet").write_text("x")
    (t / "_delta_log" / f"{0:020d}.json").unlink()                # what Delta's log cleanup does
    with pytest.raises(DeltaLogError, match=r"JSON commit 0 is missing \(the oldest JSON commit "
                                            r"left is version 1\)"):
        read_commits(t)
    for v in (1, 2):                                              # only the checkpoint is left
        (t / "_delta_log" / f"{v:020d}.json").unlink()
    with pytest.raises(DeltaLogError, match=r"JSON commit 0 is missing \(the log has no JSON "
                                            r"commit\)"):
        read_commits(t)
    # A ValueError too: e2e.maintenance_run refuses on ValueError (rule #6, checked list).
    with pytest.raises(ValueError, match="commit 0"):
        read_commits(t)


def test_read_commits_refuses_a_skipped_version(tmp_path: Path) -> None:
    t = _table(tmp_path)
    _commit(t, 4, [_add("z", 1)])                                 # version 3 is missing
    with pytest.raises(DeltaLogError, match=r"1 version\(s\) skipped between 0 and 4: "
                                            r"no JSON commit for 3\."):
        read_commits(t)
    _commit(t, 20, [_add("y", 1)])                                # versions 3, 5-19 missing
    with pytest.raises(DeltaLogError, match=r"16 version\(s\) skipped between 0 and 20: no "
                                            r"JSON commit for 3, 5, 6, 7, 8, 9, 10, 11, 12, "
                                            r"13, \.\.\."):
        read_commits(t)


def test_latest_txn_in_commits(tmp_path: Path) -> None:
    t = _table(tmp_path)
    _commit(t, 3, [{"commitInfo": {}}, _txn("other", 9), _add("d", 1)])
    _commit(t, 4, [{"commitInfo": {"operation": "OPTIMIZE"}}])
    assert latest_txn_in_commits(t, "q") == (1, True)      # newest txn for q is in v2
    assert latest_txn_in_commits(t, "other") == (9, True)
    assert latest_txn_in_commits(t, "nobody") == (None, True)  # scanned back to v0
    assert latest_txn_in_commits(tmp_path / "missing", "q") == (None, True)


def test_latest_txn_incomplete_after_log_cleanup(tmp_path: Path) -> None:
    t = _table(tmp_path)
    _commit(t, 3, [{"commitInfo": {"operation": "OPTIMIZE"}}])
    (t / "_delta_log" / f"{2:020d}.checkpoint.parquet").write_text("x")
    for v in (0, 1, 2):
        (t / "_delta_log" / f"{v:020d}.json").unlink()      # what log cleanup does
    assert latest_txn_in_commits(t, "q") == (None, False)  # must look in the checkpoint
    assert [f.name for f in newest_checkpoint_files(t)] == [f"{2:020d}.checkpoint.parquet"]


def test_newest_checkpoint_files_multi_part(tmp_path: Path) -> None:
    log = tmp_path / "_delta_log"
    log.mkdir()
    for name in (f"{10:020d}.checkpoint.parquet", f"{20:020d}.checkpoint.0000000001.0000000002"
                 ".parquet", f"{20:020d}.checkpoint.0000000002.0000000002.parquet"):
        (log / name).write_text("x")
    assert [f.name[21:] for f in newest_checkpoint_files(tmp_path)] == [
        "checkpoint.0000000001.0000000002.parquet", "checkpoint.0000000002.0000000002.parquet"]
    assert newest_checkpoint_files(tmp_path / "none") == []


# --- live files per partition (MERGE pruning expectation) and table id -----------


def _dated(tmp_path: Path) -> Path:
    t = tmp_path / "silver"
    pv = lambda d: {"partitionValues": {"event_date": d}}  # noqa: E731
    _commit(t, 0, [{"metaData": {"id": "tbl-1"}}])
    _commit(t, 1, [_add("p1", 1, **pv("2026-11-01")), _add("p2", 1, **pv("2026-11-09")),
                   _add("p3", 1, **pv("2026-11-10"))])
    _commit(t, 2, [{"remove": {"path": "p2"}}, _add("p4", 2, **pv("2026-11-09"))])
    return t


def test_live_files_in_range_counts_window_after_removes(tmp_path: Path) -> None:
    t = _dated(tmp_path)
    assert live_files_in_range(read_commits(t), "event_date", "2026-11-09", "2026-11-10") == (2, 3)
    assert live_files_in_range(read_commits(t), "event_date", "2026-11-02", "2026-11-08") == (0, 3)


def test_live_files_in_range_needs_commit_zero(tmp_path: Path) -> None:
    t = _dated(tmp_path)
    (t / "_delta_log" / f"{0:020d}.json").unlink()
    with pytest.raises(DeltaLogError, match="version 0"):
        live_files_in_range(read_commits(t), "event_date", "2026-11-01", "2026-11-30")


def test_table_id_from_newest_metadata(tmp_path: Path) -> None:
    t = _dated(tmp_path)
    assert table_id(t) == "tbl-1"
    _commit(t, 3, [{"metaData": {"id": "tbl-1", "configuration": {"x": "y"}}}])
    assert table_id(t) == "tbl-1"
    assert table_id(tmp_path / "nope") is None
