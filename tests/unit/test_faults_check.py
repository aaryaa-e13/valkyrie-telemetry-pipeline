"""Pure judges and host-side Delta readers of smoke-faults (e2e/faults_check.py)."""

from __future__ import annotations

import errno
import json
import os
import resource
import sys
import time
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from e2e import faults_check as fc

B, C = {"b1", "b2"}, {"c1"}


def _log(name: str, **fields: Any) -> str:
    return json.dumps({"msg": name, **fields})


ACTIVE = _log("FAULT INJECTION ACTIVE point=after_late")
REACHED = _log("FAULT REACHED point=after_late batch=7", point="after_late", batch_id=7)
MARKER = {"point": "after_late", "batch_id": 7, "late_rows": 2, "ontime_rows": 3}


def test_fired_needs_marker_log_line_exit_137_and_no_oom() -> None:
    assert fc.fired_problems("after_late", MARKER, [ACTIVE, REACHED], 137, False) == []
    assert "no marker" in fc.fired_problems("after_late", None, [], 137, False)[0]
    p = fc.fired_problems("after_late", MARKER, [ACTIVE], 1, True)
    assert any("0 'FAULT REACHED" in x for x in p) and any("exit code 1" in x for x in p)
    assert any("OOM" in x for x in p)
    fb = _log("FAULT FALLBACK point=after_late batch=7")
    assert any("FALLBACK" in x for x in
               fc.fired_problems("after_late", MARKER, [ACTIVE, REACHED, fb], 137, False))
    one_kind = {**MARKER, "ontime_rows": 0}
    assert any("both late and on-time" in x for x in
               fc.fired_problems("after_late", one_kind, [ACTIVE, REACHED], 137, False))


def rows(ids: set[str], n: int = 7, q: str = "q") -> list[dict[str, Any]]:
    return [{"event_id": e, "silver_query_id": q, "silver_batch_id": n} for e in sorted(ids)]


DOWN = {"offsets": True, "commits": False}


@pytest.mark.parametrize(("point", "late", "silver", "ctl"), [
    ("after_read", set(), set(), 0), ("after_late", B, set(), 0),
    ("after_silver", B, C, 0), ("after_control", B, C, 1)])
def test_down_state_per_point(point: str, late: set[str], silver: set[str], ctl: int) -> None:
    control = [{"silver_query_id": "q", "batch_id": 7}] * ctl
    assert fc.down_state_problems(point, 7, "q", B, C, rows(late), rows(silver), control,
                                  DOWN) == []
    # One step further than the point claims is caught ...
    assert fc.down_state_problems(point, 7, "q", B, C, rows(B), rows(C),
                                  [{"silver_query_id": "q", "batch_id": 7}], DOWN) != [] \
        or point == "after_control"
    # ... and so is a completed batch (the kill came too late).
    assert any("commits/7 exists" in x for x in fc.down_state_problems(
        point, 7, "q", B, C, rows(late), rows(silver), control,
        {"offsets": True, "commits": True}))


def test_down_state_rows_must_come_from_batch_n() -> None:
    p = fc.down_state_problems("after_late", 7, "q", B, C, rows(B, n=6), [], [], DOWN)
    assert p == ["late holds 0 of 2 B ids from batch 7 (want all)"]


def test_guard_exact_t_c_p() -> None:
    ok = {"mode": "resume", "control_txn": 6, "checkpoint_committed": 6,
          "checkpoint_planned": 7}
    bronze = {"mode": "resume"}
    assert fc.guard_problems("after_silver", 7, ok, bronze) == []
    assert fc.guard_problems("after_control", 7, {**ok, "control_txn": 7}, bronze) == []
    assert fc.guard_problems("after_control", 7, ok, bronze) != []          # T must be C + 1
    assert fc.guard_problems("after_late", 7, None, bronze) != []
    assert fc.guard_problems("after_late", 7, ok, {"mode": "refuse"}) != []


P3_ZERO = {"keyless_rows": 0, "rejected_rows": 0, "rejected_dup_of_accepted": 0,
           "dup_of_dlq": 0, "late_dup_of_dlq": 0, "reject_counts": {},
           "dlq_keyless_inserted_this_attempt": 0, "dlq_keyless_already_present": 0,
           "dlq_keyed_inserted_this_attempt": 0, "dlq_keyed_already_present": 0}


@pytest.mark.parametrize(("point", "late_ins", "ins"), [
    ("after_read", 2, 1), ("after_late", 0, 1), ("after_silver", 0, 0), ("after_control", 2, 1)])
def test_control_row_tells_which_attempt_wrote_it(point: str, late_ins: int, ins: int) -> None:
    row = {"late_rows": 2, "ontime_rows": 4, "in_initial_snapshot": False,
           "late_dup_of_silver": 0, "dup_of_late": 0, "late_inserted_this_attempt": late_ins,
           "inserted_this_attempt": ins, "watermark_used": 5, **P3_ZERO}
    assert fc.control_row_problems(point, row, 2, 1, 3, 5) == []
    assert fc.control_row_problems(point, {**row, "rejected_rows": 1}, 2, 1, 3, 5) != []
    assert fc.control_row_problems(point, {**row, "inserted_this_attempt": 9}, 2, 1, 3, 5) != []
    assert fc.control_row_problems(point, row, 2, 1, 3, 6) != []           # wm formula
    assert fc.control_row_problems(point, None, 2, 1, 3, 5) != []


def report(s: int, lt: int, **kw: Any) -> dict[str, Any]:
    return {"result": "PASS", "silver": {"found_unique_ids": s + lt, "duplicate_rows": 0,
                                         "silver_found_ids": s, "late_found_ids": lt,
                                         "rows_from_this_send": s + lt,
                                         "consistency": {"checkable": True},
                                         "oracle": {"verdicts": {"R4": "not checkable: x"}},
                                         **kw}}


def test_run_problems() -> None:
    assert fc.run_problems("B", report(0, 2), "late", 2) == []
    assert fc.run_problems("C", report(3, 0), "silver", 3) == []
    assert fc.run_problems("B", report(1, 1), "late", 2) != []
    assert fc.run_problems("A", report(3, 0, rows_from_this_send=2), "silver", 3) != []
    bad = report(3, 0)
    bad["silver"]["oracle"]["verdicts"]["R6b"] = "FAIL"
    assert fc.run_problems("C", bad, "silver", 3) == ["C: R6b FAIL"]


def test_classify_bronze() -> None:
    assert fc.classify_bronze(5, {"offsets": True, "commits": False}, 4) == "i"
    assert fc.classify_bronze(5, {"offsets": True, "commits": False}, 5) == "ii"
    assert fc.classify_bronze(5, {"offsets": True, "commits": True}, 5) == "iii"
    assert fc.classify_bronze(5, {"offsets": False, "commits": False}, 4) == "unknown"


def _fake_table(root: Path) -> Path:
    """A Delta-shaped folder: 2 commits, 2 live files, plus 1 empty and 1 full orphan."""
    t = root / "t"
    (t / "_delta_log" / "_staged_commits").mkdir(parents=True)
    tab = pa.table({"event_id": ["a", "b", "c"]})
    pq.write_table(tab.slice(0, 2), t / "p1.parquet")
    pq.write_table(tab.slice(2, 1), t / "p2.parquet")
    pq.write_table(tab.slice(0, 0), t / "empty.parquet")             # 0-row orphan
    pq.write_table(tab, t / "killed.parquet")                        # orphan with rows
    for v, (name, n) in enumerate((("p1.parquet", 2), ("p2.parquet", 1))):
        add = {"add": {"path": name, "dataChange": True,
                       "stats": json.dumps({"numRecords": n})}}
        (t / "_delta_log" / f"{v:020d}.json").write_text(json.dumps(add) + "\n")
    (t / "_delta_log" / "_staged_commits" / "x.json").write_text("{}")
    return t


def test_table_state_counts_rows_and_orphans(tmp_path: Path) -> None:
    st = fc.table_state(_fake_table(tmp_path))
    assert (st.version, st.rows, st.live_files) == (1, 3, 2)
    assert (st.orphan_files_empty, st.orphan_files_with_rows, st.orphan_rows) == (1, 1, 3)
    assert st.log_other_files == ["_staged_commits/x.json"]
    assert sorted(r["event_id"] for r in fc.live_rows(tmp_path / "t", ["event_id"])) == \
        ["a", "b", "c"]
    before = {"t": st.as_dict()}
    after = {"t": {**st.as_dict(), "rows": 5, "orphan_files_with_rows": 2}}
    assert fc.deltas(before, after)["t"] == {"rows": 2, "orphan_files_empty": 0,
                                            "orphan_files_with_rows": 1, "orphan_rows": 0}
    assert not list((tmp_path / "t").glob("*.deleted"))     # K3: nothing removed


def _record_sizes(t: Path) -> Path:
    """Give every add its `size`, as Delta does (`_fake_table` leaves it out)."""
    for log in sorted((t / "_delta_log").glob("*.json")):
        acts = [json.loads(ln) for ln in log.read_text().splitlines()]
        for a in acts:
            if "add" in a:
                a["add"]["size"] = (t / a["add"]["path"]).stat().st_size
        log.write_text("".join(json.dumps(a) + "\n" for a in acts))
    return t


def _cut_short(f: Path, keep: int | None = None) -> None:
    """A write stopped before the footer: 0 bytes (keep None), or its first `keep` bytes."""
    data = f.read_bytes()
    f.write_bytes(b"" if keep is None else data[:keep])


def _garble_footer(f: Path) -> None:
    data = f.read_bytes()
    f.write_bytes(data[:-12] + b"\0" * 8 + data[-4:])


def test_unreadable_orphans_get_their_own_count_never_0_rows(tmp_path: Path) -> None:
    """S7.3: two stops left 0-byte orphans and table_state crashed on them. Now each
    orphan whose footer does not read is counted and named on its own: never as empty,
    since one cut short may have held rows (owner, plan 0e)."""
    whole = fc.table_state(_fake_table(tmp_path / "whole"))
    assert (whole.orphan_files_unreadable, whole.unreadable_orphans) == (0, ())
    t = _record_sizes(_fake_table(tmp_path))
    (t / "zero.parquet").write_bytes(b"")                            # ArrowInvalid
    pq.write_table(pa.table({"event_id": ["x", "y"]}), t / "cut.parquet")
    _cut_short(t / "cut.parquet", keep=40)                           # ArrowInvalid
    pq.write_table(pa.table({"event_id": ["z"]}), t / "garbled.parquet")
    _garble_footer(t / "garbled.parquet")                            # OSError, no errno
    st = fc.table_state(t)
    assert (st.orphan_files_empty, st.orphan_files_with_rows, st.orphan_rows) == (1, 1, 3)
    assert st.orphan_files_unreadable == 3
    assert st.unreadable_orphans == ("cut.parquet", "garbled.parquet", "zero.parquet")
    assert st.as_dict()["unreadable_orphans"] == ["cut.parquet", "garbled.parquet",
                                                  "zero.parquet"]
    # their change per table, listed only where it changed; evidence written before the
    # count existed still compares
    before = whole.as_dict()
    assert fc.deltas({"t": before}, {"t": st.as_dict()})["t"] == {
        "rows": 0, "orphan_files_empty": 0, "orphan_files_with_rows": 0, "orphan_rows": 0,
        "orphan_files_unreadable": 3}
    assert "orphan_files_unreadable" not in fc.deltas({"t": before}, {"t": before})["t"]
    old = {k: v for k, v in before.items()
           if k not in ("orphan_files_unreadable", "unreadable_orphans")}
    assert fc.deltas({"t": old}, {"t": st.as_dict()})["t"]["orphan_files_unreadable"] == 3


@pytest.mark.parametrize("keep", [None, 40], ids=["0 bytes", "cut short"])
def test_an_unreadable_file_a_commit_names_is_never_excused(tmp_path: Path,
                                                            keep: int | None) -> None:
    """Only orphans may be unreadable (owner, plan 0e): a file a commit names that is not
    whole fails table_state, and the row reader fails on it too."""
    t = _record_sizes(_fake_table(tmp_path))
    assert fc.table_state(t).rows == 3
    _cut_short(t / "p1.parquet", keep)
    with pytest.raises(ValueError, match="p1.parquet: a file a commit names has"):
        fc.table_state(t)
    with pytest.raises(ValueError):                    # pyarrow's ArrowInvalid
        fc.live_rows(t, ["event_id"])


def test_a_named_file_no_longer_live_is_never_excused_either(tmp_path: Path) -> None:
    """A file a later commit removed is still named by its add (time travel reads it)."""
    t = _record_sizes(_fake_table(tmp_path))
    rm = {"remove": {"path": "p2.parquet", "dataChange": True, "deletionTimestamp": 1}}
    (t / "_delta_log" / f"{2:020d}.json").write_text(json.dumps(rm) + "\n")
    assert fc.table_state(t).live_files == 1
    _cut_short(t / "p2.parquet", keep=40)
    with pytest.raises(ValueError, match="p2.parquet: a file a commit names has 40 bytes"):
        fc.table_state(t)


def test_a_named_file_without_a_recorded_size_must_still_not_be_empty(tmp_path: Path) -> None:
    t = _fake_table(tmp_path)                          # its adds record no size
    assert fc.table_state(t).rows == 3
    _cut_short(t / "p1.parquet")
    with pytest.raises(ValueError, match="has 0 bytes on disk, its commit records None"):
        fc.table_state(t)


@pytest.mark.parametrize("code", [errno.ENOENT, errno.EACCES, errno.EIO, errno.EMFILE],
                         ids=["missing", "no permission", "disk error", "too many open files"])
def test_an_oserror_with_an_errno_is_raised_never_a_damaged_file(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, code: int) -> None:
    """Owner, 2026-12-22: an errno means a system problem. It says nothing about the file, so
    both places that read orphans raise it; without one, the file is damaged."""
    t = _fake_table(tmp_path)
    errors: list[OSError] = [OSError(code, os.strerror(code))]

    def reader(f: Path) -> int:
        raise errors[-1]

    monkeypatch.setattr(fc, "_parquet_rows", reader)
    in_8_days = time.time() + 8 * 86400
    for read in (lambda: fc.table_state(t), lambda: fc.vacuum_candidates(t, in_8_days, 168)):
        with pytest.raises(OSError) as e:
            read()
        assert e.value.errno == code
    errors.append(OSError("Couldn't deserialize thrift"))              # no errno
    assert fc.table_state(t).unreadable_orphans == ("empty.parquet", "killed.parquet")
    assert [e["unreadable"] for e in fc.vacuum_candidates(t, in_8_days, 168)["files"]] == \
        [True, True]


def test_pyarrow_gives_an_errno_to_system_problems_only(tmp_path: Path) -> None:
    """The same with real files: pins what `_orphan_rows` relies on in pyarrow."""
    f = tmp_path / "f.parquet"
    pq.write_table(pa.table({"event_id": ["a", "b"]}), f)
    whole = f.read_bytes()
    assert fc._orphan_rows(f) == 2
    _garble_footer(f)
    with pytest.raises(OSError) as e:
        pq.read_metadata(f)
    assert e.value.errno is None and fc._orphan_rows(f) is None
    with pytest.raises(FileNotFoundError):
        fc._orphan_rows(tmp_path / "gone.parquet")
    f.write_bytes(whole)
    if os.geteuid() != 0:                              # root reads it anyway
        f.chmod(0)
        with pytest.raises(PermissionError):
            fc._orphan_rows(f)
        f.chmod(0o644)
    fd = os.open(os.devnull, os.O_RDONLY)              # the lowest free descriptor
    os.close(fd)
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (fd, hard))
    try:
        with pytest.raises(OSError) as e:
            fc._orphan_rows(f)
    finally:
        resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))
    assert e.value.errno == errno.EMFILE and fc._orphan_rows(f) == 2


def test_the_orphan_readers_run_without_pyarrow_as_in_the_spark_image(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The Spark image has no pyarrow, and test_maintenance puts a Spark reader in
    `_parquet_rows`' place, so nothing around it may import pyarrow. Commit 36's first gate
    failed there, while the unit tests, which have pyarrow, passed."""
    t = _record_sizes(_fake_table(tmp_path))
    (t / "zero.parquet").write_bytes(b"")

    def reader(f: Path) -> int:
        if f.stat().st_size == 0:
            raise ValueError("0 bytes")
        return {"empty.parquet": 0, "killed.parquet": 3}[f.name]

    monkeypatch.setattr(fc, "_parquet_rows", reader)
    for name in ("pyarrow", "pyarrow.parquet"):
        monkeypatch.setitem(sys.modules, name, None)
    with pytest.raises(ModuleNotFoundError):
        import pyarrow.parquet  # noqa: F401
    st = fc.table_state(t)
    assert (st.rows, st.orphan_files_empty, st.orphan_rows) == (3, 1, 3)
    assert st.unreadable_orphans == ("zero.parquet",)
    files = fc.vacuum_candidates(t, time.time() + 8 * 86400, 168)["files"]
    assert {e["path"]: (e["rows"], e["unreadable"]) for e in files} == {
        "empty.parquet": (0, False), "killed.parquet": (3, False), "zero.parquet": (None, True)}


def test_table_state_refuses_without_commit_0(tmp_path: Path) -> None:
    t = _fake_table(tmp_path)
    (t / "_delta_log" / f"{0:020d}.json").unlink()
    with pytest.raises(ValueError, match="commit 0"):
        fc.table_state(t)


def test_live_rows_fills_columns_an_older_file_lacks(tmp_path: Path) -> None:
    t = _fake_table(tmp_path)
    pq.write_table(pa.table({"event_id": ["d"], "extra": [7]}), t / "p3.parquet")
    add = {"add": {"path": "p3.parquet", "dataChange": True,
                   "stats": json.dumps({"numRecords": 1})}}
    (t / "_delta_log" / f"{2:020d}.json").write_text(json.dumps(add) + "\n")
    got = sorted(fc.live_rows(t, ["event_id", "extra"]), key=lambda r: r["event_id"])
    assert got == [{"event_id": "a", "extra": None}, {"event_id": "b", "extra": None},
                   {"event_id": "c", "extra": None}, {"event_id": "d", "extra": 7}]



# --- slice 5 ------------------------------------------------------------------------------

STEP_MARKER = {"point": "replay_after_data", "process": "replay", "step": "late",
               "id": "rf-1"}
STEP_REACHED = _log("FAULT REACHED point=replay_after_data id=rf-1",
                    point="replay_after_data", id="rf-1")


def test_fired_for_a_step_point() -> None:
    logs = [ACTIVE, STEP_REACHED]
    assert fc.fired_problems("replay_after_data", STEP_MARKER, logs, 137, False) == []
    assert fc.fired_problems("replay_after_data", {**STEP_MARKER, "id": None}, logs, 137,
                             False) != []
    assert fc.fired_problems("replay_after_data", {**STEP_MARKER, "process": "gold"}, logs,
                             137, False) != []
    other = _log("FAULT REACHED point=replay_after_data id=rf-2",
                 point="replay_after_data", id="rf-2")
    assert any("0 'FAULT REACHED" in x for x in
               fc.fired_problems("replay_after_data", STEP_MARKER, [ACTIVE, other], 137,
                                 False))
    assert fc.fired_problems("replay_after_data", STEP_MARKER, logs, 137, True) != []


def test_after_dlq_marker_needs_dlq_rows() -> None:
    m = {"point": "after_dlq", "batch_id": 7, "late_rows": 2, "ontime_rows": 3}
    r = _log("FAULT REACHED point=after_dlq batch=7", point="after_dlq", batch_id=7)
    assert any("no DLQ rows" in x for x in fc.fired_problems("after_dlq", m, [ACTIVE, r], 137,
                                                              False))
    assert fc.fired_problems("after_dlq", {**m, "dlq_rows": 4}, [ACTIVE, r], 137, False) == []


def _dlq(eid: str | None, kind: str, reason: str, batch: int = 7, off: int = 0
         ) -> dict[str, object]:
    return {"silver_query_id": "q", "silver_batch_id": batch, "event_id": eid,
            "key_kind": kind, "kafka_partition": 1, "kafka_offset": off,
            "reason_code": reason}


def test_dlq_batch_problems() -> None:
    rows = [_dlq("e1", "event_id", "unknown_event_type"),
            _dlq(None, "offset", "not_json", off=40), _dlq("x", "event_id", "bad_enum", 6)]
    want = {("id", "e1"): "unknown_event_type", ("off", (1, 40)): "not_json"}
    assert fc.dlq_batch_problems(7, "q", rows, want) == []
    assert fc.dlq_batch_problems(7, "q", rows, {**want, ("id", "e2"): "bad_enum"}) != []
    assert fc.dlq_batch_problems(7, "q", rows, {**want, ("id", "e1"): "bad_enum"}) != []
    assert fc.dlq_batch_problems(7, "q", rows[:1], want) != []
    assert fc.dlq_batch_problems(8, "q", rows, {}) == []                  # other points


@pytest.mark.parametrize(("point", "late_ins", "ins", "d_ins", "d_present"), [
    ("after_read", 2, 1, (1, 2), (0, 0)), ("after_dlq", 2, 1, (0, 0), (1, 2)),
    ("after_late", 0, 1, (0, 0), (1, 2)), ("after_silver", 0, 0, (0, 0), (1, 2)),
    ("after_control", 2, 1, (1, 2), (0, 0))])
def test_control_row_dlq_fields_tell_which_attempt_wrote_the_dlq(
        point: str, late_ins: int, ins: int, d_ins: tuple[int, int],
        d_present: tuple[int, int]) -> None:
    rc = {"not_json": 1, "unknown_event_type": 2}
    row = {"late_rows": 2, "ontime_rows": 4, "in_initial_snapshot": False,
           "late_dup_of_silver": 0, "dup_of_late": 0, "late_inserted_this_attempt": late_ins,
           "inserted_this_attempt": ins, "watermark_used": 5, **P3_ZERO,
           "keyless_rows": 1, "rejected_rows": 2, "reject_counts": rc,
           "dlq_keyless_inserted_this_attempt": d_ins[0],
           "dlq_keyed_inserted_this_attempt": d_ins[1],
           "dlq_keyless_already_present": d_present[0],
           "dlq_keyed_already_present": d_present[1]}
    assert fc.control_row_problems(point, row, 2, 1, 3, 5, (1, 2), rc) == []
    assert fc.control_row_problems(point, row, 2, 1, 3, 5, (1, 2), {"not_json": 1}) != []
    swapped = {**row, "dlq_keyed_inserted_this_attempt": d_present[1],
               "dlq_keyed_already_present": d_ins[1]}
    assert fc.control_row_problems(point, swapped, 2, 1, 3, 5, (1, 2), rc) != []


V = {"silver": 10, "late": 4, "dlq": 7, "resolutions": 2}
STARTED = [{"phase": "started", "silver_version": 10, "late_version": 4, "dlq_version": 7,
            "resolutions_version": 2}]
SEA = {"s1", "s2"}


def test_replay_down_state() -> None:
    f = fc.replay_down_problems
    assert f("replay_after_start", "r", STARTED, "r", V, set(), set(), SEA) == []
    assert f("replay_after_start", "r", STARTED, "r", {**V, "silver": 11}, set(), set(),
             SEA) != []
    assert f("replay_after_start", "r", STARTED, "other", V, set(), set(), SEA) != []
    assert f("replay_after_start", "r", [*STARTED, {"phase": "completed"}], "r", V, set(),
             set(), SEA) != []
    data = {**V, "silver": 11}
    assert f("replay_after_data", "r", STARTED, "r", data, SEA, set(), SEA) == []
    assert f("replay_after_data", "r", STARTED, "r", data, {"s1"}, set(), SEA) != []
    assert f("replay_after_data", "r", STARTED, "r", data, SEA, SEA, SEA) != []
    res = {**data, "resolutions": 3}
    assert f("replay_after_resolutions", "r", STARTED, "r", res, SEA, SEA, SEA) == []
    assert f("replay_after_resolutions", "r", STARTED, "r", res, SEA, set(), SEA) != []


def _fields(ins: tuple[int, int], present: int, r_ins: int, r_present: int,
            before: dict[str, int], after: dict[str, int]) -> dict[str, object]:
    return {"msg": "replay completed", "resumed": True, "before": before, "after": after,
            "counts": {"silver_inserted": ins[0], "late_inserted": ins[1],
                       "already_present": present, "resolutions_inserted": r_ins,
                       "resolutions_already_present": r_present, "passed": 2,
                       "to_silver": 2, "to_late": 0}}


BOTH = [*STARTED, {"phase": "completed"}]


def test_replay_recovery() -> None:
    f = fc.replay_recovery_problems
    after_start = {**V, "silver": 11, "resolutions": 3}
    ok = _fields((2, 0), 0, 2, 0, V, after_start)
    assert f("replay_after_start", "r", ok, BOTH, 2, V) == []
    assert f("replay_after_start", "r", {**ok, "resumed": False}, BOTH, 2, V) != []
    assert f("replay_after_start", "r", ok, STARTED, 2, V) != []
    down = {**V, "silver": 11}
    ok = _fields((0, 0), 2, 2, 0, V, {**down, "resolutions": 3})
    assert f("replay_after_data", "r", ok, BOTH, 2, down) == []
    assert f("replay_after_data", "r", _fields((1, 0), 1, 2, 0, V, {**down, "resolutions": 3}),
             BOTH, 2, down) != []
    down = {**V, "silver": 11, "resolutions": 3}
    ok = _fields((0, 0), 2, 0, 2, V, down)
    assert f("replay_after_resolutions", "r", ok, BOTH, 2, down) == []
    assert f("replay_after_resolutions", "r", _fields((0, 0), 2, 0, 2, V, {**down,
             "resolutions": 4}), BOTH, 2, down) != []
    assert f("replay_after_resolutions", "r", {"msg": "replay failed"}, BOTH, 2, down) != []


def test_gold_down_state() -> None:
    runs = [{"run_id": 5, "phase": "started"}, {"run_id": 4, "phase": "started"},
            {"run_id": 4, "phase": "completed"}]
    t1 = {"match_results": {4: 8, 5: 9}, "champion_patch_stats": {4: 8}}
    t2 = {"match_results": {4: 8, 5: 9}, "champion_patch_stats": {4: 8, 5: 9}}
    f = fc.gold_down_problems
    assert f("gold_after_first_table", 5, runs, t1, "tok", "tok") == []
    assert f("gold_after_first_table", 5, runs, t2, "tok", "tok") != []
    assert f("gold_after_tables", 5, runs, t2, "tok", "tok") == []
    assert f("gold_after_tables", 5, runs, t1, "tok", "tok") != []
    assert f("gold_after_tables", 5, runs, t2, None, "tok") != []
    assert f("gold_after_tables", 5, [*runs, {"run_id": 5, "phase": "completed"}], t2,
             "tok", "tok") != []


def test_gold_recovery() -> None:
    runs = [{"run_id": 5, "phase": "started"}, {"run_id": 5, "phase": "completed"}]
    cut = {"silver": 1, "late": 2, "dlq": 3, "resolutions": 4}
    down1 = {"match_results": {5: 9}, "champion_patch_stats": {4: 8}}
    after1 = {"match_results": {5: 9}, "champion_patch_stats": {4: 8, 5: 9}}
    vd = {"match_results": 9, "champion_patch_stats": 8}
    va = {"match_results": 9, "champion_patch_stats": 9}
    ok = {"status": "resumed", "run_id": 5, "cut": cut, "match_results_version": 9,
          "champion_patch_stats_version": 9}
    f = fc.gold_recovery_problems
    assert f("gold_after_first_table", 5, ok, cut, runs, down1, after1, vd, va) == []
    assert f("gold_after_first_table", 5, {**ok, "status": "completed"}, cut, runs, down1,
             after1, vd, va) != []
    assert f("gold_after_first_table", 5, ok, {**cut, "dlq": 9}, runs, down1, after1, vd,
             va) != []
    assert f("gold_after_first_table", 5, ok, cut, runs, down1, after1, vd,
             {**va, "match_results": 10}) != []
    down2 = after2 = {"match_results": {5: 9}, "champion_patch_stats": {5: 9}}
    v2 = {"match_results": 9, "champion_patch_stats": 9}
    assert f("gold_after_tables", 5, ok, cut, runs, down2, after2, v2, v2) == []
    assert f("gold_after_tables", 5, ok, cut, runs, down2, after2, v2,
             {**v2, "champion_patch_stats": 10}) != []


def test_gold_while_down() -> None:
    cut = {"silver": 1, "late": 2, "dlq": 3, "resolutions": 4}
    fields = {"status": "completed", "cut_source": "control q/6", "cut": cut}
    f = fc.gold_while_down_problems
    assert f(fields, 0, "control q/6", cut, {"dlq": 4}, {"a", "x"}, {"a"}, {"b"}) == []
    assert f(fields, 0, "control q/7", cut, {"dlq": 4}, {"a"}, {"a"}, {"b"}) != []
    assert f(fields, 0, "control q/6", cut, {"dlq": 3}, {"a"}, {"a"}, {"b"}) != []
    assert f(fields, 0, "control q/6", cut, {"late": 9}, {"a", "b"}, {"a"}, {"b"}) != []
    assert f(fields, 0, "control q/6", cut, {"late": 9}, set(), {"a"}, {"b"}) != []
    assert f({**fields, "status": "up_to_date"}, 0, "control q/6", cut, {}, set(), set(),
             set()) != []
