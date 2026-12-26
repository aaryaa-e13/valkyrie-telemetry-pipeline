"""What every page has: the source, the strip on top, and what to say when there is nothing."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

import streamlit as st

from dashboard.numbers import age, moment
from dashboard.snapshot import SnapshotSource
from dashboard.source import Source, SourceError, flag_limit, open_source
from dashboard.tables import Answer

# Two colours of Phase 8's dashboards, checked there for colour-blind readers. Shapes differ too.
BLUE, ORANGE, GREY = "#338ced", "#e76624", "#9c9c9c"


@st.cache_resource
def source() -> Source:
    """One for all visitors: the tables are read once per release."""
    return open_source()


def limit_of(version: int) -> float | None:
    """The limit of the flag rule with this version; None if our settings are of another one."""
    s = source()
    of, limit = s.limit if isinstance(s, SnapshotSource) and s.limit else flag_limit()
    return limit if of == version else None


def strip(answer: Answer) -> None:
    """Which release these numbers are, and whether to trust them."""
    r = answer.release
    if answer.note:
        st.warning(f"{answer.note} Below are the last good numbers, released "
                   f"{moment(r.released_at)}.", icon=":material/history:")
    old = age(datetime.now(UTC) - r.released_at)
    columns = st.columns([5, 3, 2, 2, 2])
    for column, (label, value) in zip(columns, (
            ("Released (UTC)", f"{r.released_at:%Y-%m-%d %H:%M}"), ("Age", old),
            ("Build", str(r.build_id)),
            ("Load", str(r.load_id)), ("Gold run", str(r.gold_run_id))), strict=True):
        column.metric(label, value)
    s = source()
    saved = isinstance(s, SnapshotSource)
    if saved and s.example:
        st.info("Example data: matches made by the simulator for the tests. Spark never saw them, "
                "so nothing was compared with its gold.", icon=":material/science:")
    elif r.equal:
        st.markdown(":material/check_circle: Every column equals Spark's gold.",
                    help="Before a release, every value of the matches and of the champions' "
                         "numbers is compared with the tables that Spark made from the same "
                         "events. Gold has no table of players: dbt's tests check those against "
                         "the raw events.")
    else:
        st.error("The newest comparison with Spark's gold found differences.",
                 icon=":material/error:")
    if saved:
        st.caption("From a saved snapshot of this release, not from the live warehouse.")


def page(title: str, draw: Callable[[Answer], None]) -> None:
    """One page: title, strip, and then its own part."""
    st.title(title)
    try:
        answer = source().read()
    except SourceError as exc:
        st.error(str(exc), icon=":material/error:")
        return
    strip(answer)
    draw(answer)
