"""Phase 4 slice 2 (plan section 6, D4.2): the labels gate of R4/R5, pure parts.

R4/R5 trust the manifest's band labels. The labels hold only if no row could push the
watermark (W = 60 s) past a keep event. The gate judges R4/R5 only when one of these holds:
(a) every row of the run came from one silver batch; (b) the run's own span is under W
(isolation's formula on its own rows); (c) the job kept up: every keep row's batch started
less than W after the row's event time, and not before the row's Kafka time. Verdict order:
W check, labels, isolation. With `isolation_decides_under_c=False` (C6, not adopted until
the owner's OK) isolation no longer decides when (c) holds.
"""

from __future__ import annotations

from typing import Any

from streaming import oracle as orc
from streaming.oracle import US, KeepRow, labels_gate

W = 60
B0, B1 = ("q-1", 0), ("q-1", 1)
T = 1_000_000 * US                     # any event time, epoch microseconds


def keep(eid: str, batch: tuple[str, int], t: int, k: int | None) -> KeepRow:
    return KeepRow(eid, batch, t, k)


def gate(batches: list[tuple[str, int]], min_t: int | None = T,
         own_max: int | None = T + 100 * US, rows: list[KeepRow] | None = None,
         at: dict[tuple[str, int], int | None] | None = None, w: int | None = W
         ) -> dict[str, Any]:
    return labels_gate(w, batches, min_t, own_max, rows or [], at or {})


# --- each condition alone -----------------------------------------------------------------

def test_a_one_silver_batch_alone() -> None:
    g = gate([B0], rows=[keep("e", B0, T, T + US)], at={B0: T + 10 * 60 * US})
    assert (g["checkable"], g["condition"], g["conditions_met"]) == (True, "a", ["a"])
    assert g["a"] == {"holds": True, "silver_batches": 1}
    assert g["c"]["max_wait_ms"] == 600_000 and g["c"]["holds"] is False


def test_b_own_span_under_w_alone() -> None:
    g = gate([B0, B1], own_max=T + 59 * US, rows=[keep("e", B0, T, T + US)],
             at={B0: T + 10 * 60 * US, B1: T + 10 * 60 * US})
    assert (g["checkable"], g["condition"], g["conditions_met"]) == (True, "b", ["b"])
    assert g["b"]["margin_ms"] == 1000


def test_c_kept_up_alone() -> None:
    rows = [keep("e0", B0, T, T + US), keep("e1", B1, T + 30 * US, T + 31 * US)]
    g = gate([B0, B1], own_max=T + 100 * US, rows=rows,
             at={B0: T + 59 * US, B1: T + 70 * US})
    assert (g["checkable"], g["condition"], g["conditions_met"]) == (True, "c", ["c"])
    assert (g["c"]["keep_rows"], g["c"]["max_wait_ms"], g["c"]["max_wait_event"]) \
        == (2, 59_000, "e0")


def test_none_holds_names_all_three() -> None:
    g = gate([B0, B1], own_max=T + 60 * US, rows=[keep("e", B0, T, T + US)],
             at={B0: T + 60 * US})
    assert (g["checkable"], g["condition"], g["conditions_met"]) == (False, None, [])
    assert g["reason"] == ("labels may not hold ((a) 2 silver batches; (b) own span: "
                           "own_max >= min_t + W (margin 0 ms); (c) max keep wait "
                           "60000 ms >= W)")


def test_conditions_met_lists_every_one_that_holds() -> None:
    g = gate([B0], own_max=T + US, rows=[keep("e", B0, T, T + US)], at={B0: T + 2 * US})
    assert (g["condition"], g["conditions_met"]) == ("a", ["a", "b", "c"])


# --- boundaries ---------------------------------------------------------------------------

def test_b_boundary_own_max_equal_to_min_t_plus_w_is_not_checkable() -> None:
    assert gate([B0, B1], own_max=T + 60 * US)["b"]["holds"] is False
    assert gate([B0, B1], own_max=T + 60 * US - 1)["b"]["holds"] is True


def test_c_boundary_a_wait_equal_to_w_is_not_checkable() -> None:
    rows = [keep("e", B0, T, T)]
    assert gate([B0, B1], rows=rows, at={B0: T + 60 * US})["c"]["holds"] is False
    assert gate([B0, B1], rows=rows, at={B0: T + 60 * US - 1})["c"]["holds"] is True


def test_c_a_keep_row_with_a_kafka_time_after_its_batch_start_is_a_clock_problem() -> None:
    rows = [keep("e", B0, T, T + 2 * US)]
    g = gate([B0, B1], rows=rows, at={B0: T + US})
    assert g["c"]["holds"] is False and g["c"]["clock_problems"] == 1
    assert "(c) 1 keep rows with no Kafka time, no batch start, or a Kafka time after " \
           "their batch started" in g["reason"]
    assert gate([B0, B1], rows=rows, at={B0: T + 2 * US})["c"]["holds"] is True   # equal: ok


def test_c_a_keep_row_without_a_kafka_time_or_batch_start_cannot_be_checked() -> None:
    assert gate([B0, B1], rows=[keep("e", B0, T, None)], at={B0: T + US})["c"]["holds"] \
        is False
    assert gate([B0, B1], rows=[keep("e", B0, T, T)], at={B0: None})["c"]["holds"] is False
    assert gate([B0, B1], rows=[keep("e", B0, T, T)], at={})["c"]["holds"] is False


def test_c_holds_with_no_keep_row_found() -> None:
    # Every found row is may_drop (or every keep row is lost, which R2 and R5 judge).
    assert gate([B0, B1])["c"] == {"holds": True, "keep_rows": 0, "max_wait_ms": None,
                                   "max_wait_event": None, "clock_problems": 0,
                                   "clock_examples": []}


# --- rows without a Kafka time, an empty run, no W -------------------------------------------

def test_b_rows_without_a_kafka_time_are_ignored() -> None:
    # own_max None: no keyed row of the run has a Kafka time (or each is past the S1
    # tolerance), so none of them feeds the watermark.
    g = gate([B0, B1], own_max=None)
    assert g["b"]["holds"] is True and g["b"]["margin_ms"] is None
    assert gate([B0, B1], min_t=None, own_max=None)["b"]["holds"] is False


def test_an_empty_run_is_not_checkable() -> None:
    g = gate([])
    assert (g["checkable"], g["reason"]) == (False, "no row of the run is in silver or late")


def test_no_w_is_not_checkable() -> None:
    assert gate([B0], w=None)["reason"].startswith("no W")


# --- verdicts: W check, labels, isolation; C6 -----------------------------------------------

R6 = {"r6a": {"violations": 0}, "r6b": {"violations": 0}, "r6d": {"violations": 0},
      "r6c": {"formula_mismatches": 0, "goes_down": 0, "batches_checked": 1}}


def oracle(w_ok: bool = True, met: list[str] | None = None, iso_ok: bool = True,
           r5: int = 0) -> dict[str, Any]:
    met = ["c"] if met is None else met
    return {"w_check": {"checkable": w_ok, "reason": None if w_ok else "w differs"},
            "labels": {"checkable": bool(met), "conditions_met": met,
                       "condition": met[0] if met else None,
                       "reason": None if met else "labels may not hold (x)"},
            "isolation": {"checkable": iso_ok, "reason": None if iso_ok else "not isolated"},
            "r4_r5": {"r4_violations": 0, "r5_violations": r5}, "r6": R6}


def test_verdict_order_w_check_then_labels_then_isolation() -> None:
    assert orc.verdicts(oracle(w_ok=False, met=[], iso_ok=False))["R4"] \
        == "not checkable: W check: w differs"
    assert orc.verdicts(oracle(met=[], iso_ok=False))["R4"] \
        == "not checkable: labels may not hold (x)"
    assert orc.verdicts(oracle(iso_ok=False))["R5"] == "not checkable: isolation: not isolated"
    assert orc.verdicts(oracle())["R4"] == "PASS"
    assert orc.verdicts(oracle(r5=1))["R5"] == "FAIL"


def test_c6_isolation_no_longer_decides_under_c_only_with_the_switch() -> None:
    off = {"isolation_decides_under_c": False}
    assert orc.verdicts(oracle(iso_ok=False), **off)["R5"] == "PASS"
    assert orc.verdicts(oracle(iso_ok=False, r5=1), **off)["R5"] == "FAIL"
    assert orc.verdicts(oracle(met=["a", "c"], iso_ok=False), **off)["R5"] == "PASS"
    # (a) or (b) without (c): isolation still decides
    for met in (["a"], ["b"], ["a", "b"]):
        assert orc.verdicts(oracle(met=met, iso_ok=False), **off)["R5"] \
            == "not checkable: isolation: not isolated"
    # the default is today's rule: isolation decides everywhere
    assert orc.verdicts(oracle(iso_ok=False))["R5"] == "not checkable: isolation: not isolated"
