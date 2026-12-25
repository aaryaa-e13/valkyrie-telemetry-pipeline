"""streaming/oracle_replay.py: R12a-i on hand-built inputs (no Spark; D3.8)."""

from __future__ import annotations

import copy
from typing import Any

import pytest

from streaming import oracle_replay as orp

WM = 1_000_000          # the batch's watermark (micros)
Q = "q-1"


def _cut(s: int, lt: int, d: int, r: int) -> dict[str, int]:
    return {"silver_version": s, "late_version": lt, "dlq_version": d,
            "resolutions_version": r}


def _world() -> dict[str, Any]:
    """One correct replay rp-1: e-on -> silver, e-late -> late, e-bad stays open."""
    started = {"replay_id": "rp-1", "phase": "started", **_cut(3, 2, 5, 1),
               "counts": {"silver_rows": 10, "late_rows": 4}}
    completed = {"replay_id": "rp-1", "phase": "completed", **_cut(4, 3, 5, 2),
                 "counts": {"after:silver_rows": 11, "after:late_rows": 5, "selected": 3,
                            "passed": 2, "to_silver": 1, "to_late": 1}}
    res = [{"dlq_key": "id:e-on", "event_id": "e-on", "resolved_to": "silver",
            "resolved_by": "replay", "replay_id": "rp-1", "rules_version_used": 2},
           {"dlq_key": "id:e-late", "event_id": "e-late", "resolved_to": "late",
            "resolved_by": "replay", "replay_id": "rp-1", "rules_version_used": 2}]
    acc = [orp.Accepted("e-on", "silver", "replay", "rp-1", Q, 1, None, ()),
           orp.Accepted("e-late", "late", "replay", "rp-1", Q, 1, WM, ())]
    sel = [orp.Entry("id:e-on", "e-on", Q, 1, WM + 5, WM, True, ()),
           orp.Entry("id:e-late", "e-late", Q, 1, WM - 5, WM, True, ()),
           orp.Entry("id:e-bad", "e-bad", Q, 1, WM + 5, WM, False, ())]
    x = orp.ReplayInputs(
        "rp-1", started, completed, sel, 10, 11, 4, 5,
        {"bad_enum": 3, "bad_type": 1}, {"bad_enum": 1, "bad_type": 1},
        {"silver": [(4, "replay:rp-1")], "late": [(3, "replay:rp-1")],
         "resolutions": [(2, "replay:rp-1")]},
        {"id:e-on": "bad_enum", "id:e-late": "bad_enum", "id:e-bad": "bad_enum"})
    return {"audit": [started, completed], "res": res, "acc": acc, "wm": {(Q, 1): WM},
            "x": x, "cuts": [("control q-1/1", (3, 2, 5, 1)), ("control q-1/2", (5, 4, 6, 2))]}


def _r12(w: dict[str, Any]) -> dict[str, Any]:
    return orp.r12(w["audit"], w["res"], w["acc"], w["wm"], [w["x"]], w["cuts"])


def _failing(w: dict[str, Any]) -> set[str]:
    out = _r12(w)
    return {p for p in orp.PARTS if out[p]["violations"]}


def _with(w: dict[str, Any], **change: Any) -> dict[str, Any]:
    w = copy.deepcopy(w)
    w["x"] = orp.ReplayInputs(**{**w["x"].__dict__, **change})
    return w


def test_a_correct_replay_passes() -> None:
    out = _r12(_world())
    assert orp.r12_verdict(out) == ("PASS", [])
    assert (out["replays"], out["replay_ids"], out["resolutions_by_replay"]) == (
        1, ["rp-1"], 2)


def test_started_without_completed_is_incomplete() -> None:
    w = _world()
    w["audit"] = w["audit"][:1]
    out = _r12(w)
    assert out["R12a"]["violations"] == 1
    assert "re-run the same id" in out["R12a"]["examples"][0]


def test_two_started_rows_fail_a() -> None:
    w = _world()
    w["audit"].append(dict(w["audit"][0]))
    assert "R12a" in _failing(w)


def test_a_flipped_resolved_to_fails_c() -> None:
    w = _world()
    w["res"][0]["resolved_to"] = "late"
    assert _failing(w) == {"R12b", "R12c"}     # to_silver/to_late recounted from resolutions


def test_a_row_in_both_tables_fails_c() -> None:
    w = _world()
    w["acc"].append(orp.Accepted("e-on", "late", "replay", "rp-1", Q, 1, WM, ()))
    assert "R12c" in _failing(w)


def test_an_on_time_row_in_late_fails_d() -> None:
    w = _world()
    w["acc"][0] = orp.Accepted("e-on", "late", "replay", "rp-1", Q, 1, WM, ())
    w["res"][0]["resolved_to"] = "late"
    assert "R12d" in _failing(w)


def test_a_watermark_that_differs_from_the_control_row_fails_d() -> None:
    w = _world()
    w["wm"] = {(Q, 1): WM + 1}
    assert _failing(w) == {"R12d"}


def test_a_row_moved_to_another_batch_fails_d() -> None:
    w = _world()
    w["acc"][0] = orp.Accepted("e-on", "silver", "replay", "rp-1", Q, 7, None, ())
    assert _failing(w) == {"R12d"}


def test_a_replay_row_without_its_resolution_fails_e() -> None:
    w = _world()
    w["acc"].append(orp.Accepted("e-x", "silver", "replay", "rp-1", Q, 1, None, ()))
    assert _failing(w) == {"R12e"}


def test_a_stream_row_with_a_replay_id_fails_e() -> None:
    w = _world()
    w["acc"].append(orp.Accepted("e-y", "silver", None, "rp-1", Q, 1, None, ()))
    assert _failing(w) == {"R12e"}


def test_a_dlq_key_resolved_twice_fails_f() -> None:
    w = _world()
    w["res"].append({**w["res"][0], "resolved_by": "valid_copy", "replay_id": None})
    assert "R12f" in _failing(w)


def test_a_resolved_entry_verify_rejects_fails_g() -> None:
    """T4's shape: the still-failing entry resolved and inserted."""
    w = _world()
    w["res"].append({"dlq_key": "id:e-bad", "event_id": "e-bad", "resolved_to": "silver",
                     "resolved_by": "replay", "replay_id": "rp-1", "rules_version_used": 2})
    w["acc"].append(orp.Accepted("e-bad", "silver", "replay", "rp-1", Q, 1, None, ()))
    assert "R12g" in _failing(w)


def test_a_missed_entry_fails_b_and_g() -> None:
    """T5's shape: one resolution and its row removed."""
    w = _world()
    w["res"] = w["res"][1:]
    w["acc"] = w["acc"][1:]
    assert _failing(w) == {"R12b", "R12g"}


def test_edited_after_counts_fail_b() -> None:
    w = _world()
    w["x"].completed["counts"]["after:silver_rows"] = 12
    assert _failing(w) == {"R12b"}


def test_flags_that_differ_from_verify_fail_g() -> None:
    w = _world()
    w["acc"][0] = orp.Accepted("e-on", "silver", "replay", "rp-1", Q, 1, None,
                               ("future_ts",))
    assert _failing(w) == {"R12g"}


def test_a_commit_without_the_replay_metadata_fails_h() -> None:
    w = _with(_world(), commit_meta={"silver": [(4, None)], "late": [(3, "replay:rp-1")],
                                     "resolutions": [(2, "replay:rp-1")]})
    assert _failing(w) == {"R12h"}


def test_a_dlq_write_during_the_replay_fails_h() -> None:
    w = _world()
    w["x"].completed["dlq_version"] = 6
    assert "R12h" in _failing(w)


@pytest.mark.parametrize("cut", [(5, 2, 5, 1), (2, 9, 9, 9)], ids=["crossed", "behind"])
def test_cuts_not_ordered_fail_i(cut: tuple[int, ...]) -> None:
    w = _world()
    w["cuts"].append(("control q-1/3", cut))
    assert _failing(w) == {"R12i"}


def test_equal_cuts_are_ordered() -> None:
    p = orp.Part()
    orp.cuts_ordered([("a", (1, 1, 1, 1)), ("b", (1, 1, 1, 1)), ("c", (2, 1, 3, 1))], p)
    assert p.violations == 0


def test_not_checkable_verdict() -> None:
    v, notes = orp.r12_verdict({"checkable": False, "reason": "no replays table"})
    assert v.startswith("not checkable") and notes


# --- scope (slice 3 part 2, option b) -----------------------------------------------------

DONE = [("rp-1", (4, 3, 5, 2)), ("rp-2", (6, 3, 5, 3)), ("rp-3", (8, 4, 6, 4))]


def _state(rid: str, cut: tuple[int, ...]) -> dict[str, Any]:
    return {"replay_id": rid, "cut": dict(zip(orp.CUT_KEYS, cut, strict=True)),
            "recorded_at": "t"}


def test_scope_all_and_replay_id() -> None:
    assert orp.scope_replays(DONE, "all")["in_scope"] == ["rp-1", "rp-2", "rp-3"]
    s = orp.scope_replays(DONE, "replay-id", "rp-2")
    assert (s["in_scope"], s["skipped"], s["error"]) == (["rp-2"], ["rp-1", "rp-3"], None)
    assert "no completed replay" in orp.scope_replays(DONE, "replay-id", "rp-9")["error"]


def test_scope_default_runs_only_replays_newer_than_the_state() -> None:
    s = orp.scope_replays(DONE, "default", state=_state("rp-1", (4, 3, 5, 2)))
    assert (s["in_scope"], s["skipped"]) == (["rp-2", "rp-3"], ["rp-1"])
    s = orp.scope_replays(DONE, "default", state=_state("rp-3", (8, 4, 6, 4)))
    assert (s["in_scope"], s["skipped"]) == ([], ["rp-1", "rp-2", "rp-3"])


@pytest.mark.parametrize("state", [None, _state("rp-9", (4, 3, 5, 2)),
                                   _state("rp-1", (4, 3, 5, 9))],
                         ids=["no file", "unknown id", "cut differs"])
def test_scope_default_without_a_usable_state_checks_every_replay(
        state: dict[str, Any] | None) -> None:
    s = orp.scope_replays(DONE, "default", state=state)
    assert s["in_scope"] == ["rp-1", "rp-2", "rp-3"] and s["note"]


def test_a_replay_out_of_scope_skips_b_g_h_but_d_and_i_still_run() -> None:
    """The heavy inputs are left out (as verify does for a skipped replay): a tampered
    row class (d) and a crossed cut (i) are still found; a b-only tamper is not."""
    w = _world()
    rows = {e.dlq_key: orp.DlqRow(e.dlq_key, e.silver_query_id, e.silver_batch_id,
                                  e.event_time_us, e.watermark_used_us)
            for e in w["x"].selected}
    scope = orp.scope_replays([("rp-1", (4, 3, 5, 2))], "default",
                              state=_state("rp-1", (4, 3, 5, 2)))

    def failing(world: dict[str, Any]) -> set[str]:
        out = orp.r12(world["audit"], world["res"], world["acc"], world["wm"], [],
                      world["cuts"], rows, scope)
        assert out["heavy_checked"] == [] and out["scope"]["skipped"] == ["rp-1"]
        return {p for p in orp.PARTS if out[p]["violations"]}

    assert failing(w) == set()
    t3 = copy.deepcopy(w)
    t3["acc"][0] = orp.Accepted("e-on", "late", "replay", "rp-1", Q, 1, WM, ())
    t3["res"][0]["resolved_to"] = "late"
    assert failing(t3) == {"R12d"}
    t8 = copy.deepcopy(w)
    t8["cuts"].append(("control q-1/3", (5, 2, 5, 1)))      # crosses the replay's cut
    assert failing(t8) == {"R12i"}
    t6 = copy.deepcopy(w)
    t6["audit"][1]["counts"]["after:silver_rows"] = 12      # R12b only: not seen here
    assert failing(t6) == set()
    assert _failing(t6) == {"R12b"}                          # seen with rp-1 in scope


def test_a_resolution_without_a_dlq_row_fails_d() -> None:
    w = _world()
    out = orp.r12(w["audit"], w["res"], w["acc"], w["wm"], [], w["cuts"], {}, None)
    assert out["R12d"]["violations"] == 2


def test_the_state_candidate_is_the_newest_completed_replay() -> None:
    out = _r12(_world())
    assert out["state_candidate"] == {"replay_id": "rp-1", "cut": {
        "silver": 4, "late": 3, "dlq": 5, "resolutions": 2}}
    w = _world()
    one = orp.scope_replays([("rp-1", (4, 3, 5, 2))], "replay-id", "rp-1")
    out = orp.r12(w["audit"], w["res"], w["acc"], w["wm"], [w["x"]], w["cuts"], None, one)
    assert out["state_candidate"] is None                    # --replay-id proposes nothing
    w["audit"] = w["audit"][:1]                               # started only
    assert _r12(w)["state_candidate"] is None


# --- slice 6 (D3.11): a replay whose cut does not read -------------------------------------

def _dlq_rows(w: dict[str, Any]) -> dict[str, Any]:
    """As verify passes them (lake-wide), since the unreadable replay has no inputs."""
    return {e.dlq_key: orp.DlqRow(e.dlq_key, e.silver_query_id, e.silver_batch_id,
                                  e.event_time_us, e.watermark_used_us)
            for e in w["x"].selected}


def test_an_unreadable_cut_is_not_checkable_and_never_the_state_candidate() -> None:
    w = _world()
    bad = [{"replay_id": "rp-1", "error": "FileNotFoundException: part-1.parquet"}]
    out = orp.r12(w["audit"], w["res"], w["acc"], w["wm"], [], w["cuts"], _dlq_rows(w), None, bad)
    v, notes = orp.r12_verdict(out)
    assert v == "not checkable: cuts of replays ['rp-1'] do not read", (v, notes)
    assert notes == ["R12b, g, h not checkable for replays ['rp-1']: their cuts do not read "
                     "(FileNotFoundException: part-1.parquet)"]
    assert out["state_candidate"] is None and out["unreadable_cuts"] == bad


def test_a_failing_part_still_fails_next_to_an_unreadable_cut() -> None:
    w = _world()
    w["res"] = [*w["res"], {**w["res"][0]}]                    # R12f: two resolutions
    bad = [{"replay_id": "rp-1", "error": "x"}]
    out = orp.r12(w["audit"], w["res"], w["acc"], w["wm"], [], w["cuts"], _dlq_rows(w), None, bad)
    v, notes = orp.r12_verdict(out)
    assert v == "FAIL" and any(n.startswith("R12f") for n in notes)
    assert any(n.startswith("R12b, g, h not checkable") for n in notes)


# --- a replay that heals messages whose schema number was unknown (Phase 5, D5.4) ----------

def _healed() -> dict[str, Any]:
    """rp-1 also heals off:t/0/7 (event h), finds a second copy of it, and settles h's damaged
    entry."""
    w = _world()
    more = [("off:t/0/7", "replay"), ("off:t/0/8", "duplicate"), ("id:h", "valid_copy")]
    w["res"] += [{"dlq_key": k, "event_id": "h", "resolved_to": "silver", "resolved_by": by,
                  "replay_id": "rp-1", "rules_version_used": 2} for k, by in more]
    w["acc"].append(orp.Accepted("h", "silver", "replay", "rp-1", Q, 1, None, ()))
    w["dlq"] = {k: orp.DlqRow(k, Q, 1, t, WM, eid, why) for k, t, eid, why in (
        ("id:e-on", WM + 5, "e-on", "bad_enum"), ("id:e-late", WM - 5, "e-late", "bad_enum"),
        ("off:t/0/7", WM + 5, "h", "unknown_schema_id"),
        ("off:t/0/8", WM + 5, "h", "unknown_schema_id"), ("id:h", WM + 5, "h", "bad_enum"))}
    x = w["x"]
    sel = [*x.selected, *(orp.Entry(k, "h", Q, 1, WM + 5, WM, True, ())
                          for k in ("off:t/0/7", "off:t/0/8"))]
    w["audit"][1] = {**x.completed, "counts": {
        **x.completed["counts"], "after:silver_rows": 12, "selected": 5, "passed": 4,
        "to_silver": 2}}
    return _with(w, completed=w["audit"][1], selected=sel, s_after=12,
                 d_open_before={"bad_enum": 4, "bad_type": 1, "unknown_schema_id": 2},
                 selected_reason={**x.selected_reason, "off:t/0/7": "unknown_schema_id",
                                  "off:t/0/8": "unknown_schema_id"})


def _failing_healed(w: dict[str, Any]) -> set[str]:
    out = orp.r12(w["audit"], w["res"], w["acc"], w["wm"], [w["x"]], w["cuts"], w["dlq"])
    return {p for p in orp.PARTS if out[p]["violations"]}


def test_a_healing_replay_passes() -> None:
    assert _failing_healed(_healed()) == set()


def test_the_bytes_say_another_event_than_the_resolution() -> None:
    w = _healed()
    w["dlq"]["off:t/0/7"] = orp.DlqRow("off:t/0/7", Q, 1, WM + 5, WM, "other",
                                       "unknown_schema_id")
    assert _failing_healed(w) == {"R12c"}


def test_a_copy_called_double_whose_event_is_nowhere() -> None:
    w = _healed()
    w["res"][3]["event_id"] = "nowhere"
    assert "R12c" in _failing_healed(w)


def test_a_copy_that_was_dropped_without_a_word() -> None:
    w = _healed()
    del w["res"][3]
    assert _failing_healed(w) == {"R12b", "R12g"}


def test_an_unknown_way_to_resolve() -> None:
    w = _healed()
    w["res"][4]["resolved_by"] = "magic"
    assert "R12c" in _failing_healed(w)
