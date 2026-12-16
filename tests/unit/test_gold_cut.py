"""Phase 3 slice 4: gold's own cut choice and run decision (streaming/gold.py, pure parts).

Plan 3.2-3.3: the newest cut of a chain; unordered cuts refused; a tie takes the control
row; resume an incomplete run at its own cut; up to date; backwards refused.
"""

from __future__ import annotations

from typing import Any

import pytest

from streaming import gold as gd


def _c(source: str, *v: int) -> gd.Cut:
    return gd.Cut(source, tuple(v))  # type: ignore[arg-type]


def _phase(cut: tuple[int, ...], source: str = "control q/1") -> dict[str, Any]:
    return {"cut_source": source, **{f"{k}_version": v for k, v in
                                     zip(gd.CUT_KEYS, cut, strict=True)}}


def test_the_newest_cut_of_a_chain() -> None:
    cuts = [_c("control q/2", 5, 2, 3, 1), _c("control q/1", 4, 2, 3, 1),
            _c("replay rp-1", 6, 3, 3, 2)]
    assert gd.newest_cut(cuts).source == "replay rp-1"


def test_a_tie_takes_the_control_row() -> None:
    cuts = [_c("replay rp-1", 6, 3, 3, 2), _c("control q/3", 6, 3, 3, 2)]
    assert gd.newest_cut(cuts).source == "control q/3"


@pytest.mark.parametrize("b", [(4, 3, 3, 1), (6, 1, 3, 1), (5, 2, 2, 2)])
def test_cuts_that_are_not_ordered_are_refused(b: tuple[int, ...]) -> None:
    with pytest.raises(gd.GoldRefused, match="cuts not ordered: a second writer"):
        gd.newest_cut([_c("control q/1", 5, 2, 3, 1), _c("replay rp-1", *b)])


def test_no_cut_is_refused() -> None:
    with pytest.raises(gd.GoldRefused, match="no recorded cut"):
        gd.newest_cut([])


def test_decide_first_run_new_run_up_to_date_resume_backwards() -> None:
    newest = _c("control q/2", 5, 2, 3, 1)
    assert gd.decide({}, newest) == gd.Decision("run", 1, newest)
    done = {1: {"started": _phase((4, 2, 3, 1)), "completed": _phase((4, 2, 3, 1))}}
    assert gd.decide(done, newest) == gd.Decision("run", 2, newest)
    same = {1: {"started": _phase((5, 2, 3, 1)), "completed": _phase((5, 2, 3, 1))}}
    assert gd.decide(same, newest).action == "up_to_date"
    crashed = {**done, 2: {"started": _phase((4, 2, 3, 1), "control q/1")}}
    d = gd.decide(crashed, _c("control q/9", 9, 9, 9, 9))
    assert (d.action, d.run_id, d.cut.versions) == ("resume", 2, (4, 2, 3, 1))
    ahead = {1: {"started": _phase((6, 2, 3, 1)), "completed": _phase((6, 2, 3, 1))}}
    with pytest.raises(gd.GoldRefused, match="cut went backwards"):
        gd.decide(ahead, newest)
