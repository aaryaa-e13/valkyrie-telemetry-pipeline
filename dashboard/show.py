"""What every page has: the menu, the source, the strip on top, and what to say when there is
nothing."""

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
REPO = "https://github.com/aaryaa-e13/valkyrie-telemetry-pipeline"

# Who opens the source. The public page (public/app.py) puts the snapshot here.
opener: Callable[[], Source] = open_source


def menu() -> None:
    """The three pages. The paths count from the start file, start/app.py or public/app.py."""
    st.set_page_config(page_title="VALKYRIE", page_icon=":material/monitoring:", layout="wide")
    st.navigation([
        st.Page("../pages/champions.py", title="Champions", icon=":material/leaderboard:",
                default=True),
        st.Page("../pages/matches.py", title="Matches", icon=":material/swords:"),
        st.Page("../pages/players.py", title="Players to look at", icon=":material/person_search:"),
    ]).run()


@st.cache_resource
def source() -> Source:
    """One for all visitors: the tables are read once per release."""
    return opener()


def limit_of(version: int) -> float | None:
    """The limit of the flag rule with this version; None if our settings are of another one."""
    s = source()
    of, limit = s.limit if isinstance(s, SnapshotSource) and s.limit else flag_limit()
    return limit if of == version else None


def saved_run() -> bool:
    """A saved snapshot of matches that went through the whole pipeline, and not example data."""
    s = source()
    return isinstance(s, SnapshotSource) and not s.example


def strip(answer: Answer) -> None:
    """What these numbers are, and whether to trust them. Who runs the warehouse sees which release
    it is; a visitor of the saved snapshot sees what the project is (D9.7)."""
    r, s = answer.release, source()
    saved = isinstance(s, SnapshotSource)
    example = isinstance(s, SnapshotSource) and s.example
    if answer.note:
        st.warning(f"{answer.note} Below are the last good numbers, released "
                   f"{moment(r.released_at)}.", icon=":material/history:")
    if saved_run():
        matches = answer.tables["marts.fct_match"].num_rows
        st.markdown(f"These **{matches:,} simulated matches** went through Kafka, Spark, Delta "
                    "Lake, dbt and PostgreSQL, and in other runs the same pipeline was killed on "
                    f"purpose and no event was lost or counted twice ([the code]({REPO})).")
    else:
        old = age(datetime.now(UTC) - r.released_at)
        columns = st.columns([5, 3, 2, 2, 2])
        for column, (label, value) in zip(columns, (
                ("Released (UTC)", f"{r.released_at:%Y-%m-%d %H:%M}"), ("Age", old),
                ("Build", str(r.build_id)),
                ("Load", str(r.load_id)), ("Gold run", str(r.gold_run_id))), strict=True):
            column.metric(label, value)
    if example:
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
    if example:
        st.caption("From a saved snapshot of this release, not from the live warehouse.")
    elif saved:
        st.caption(f"A saved snapshot of {r.released_at.day} {r.released_at:%B %Y}, not the live "
                   "warehouse.")


def about() -> None:
    """On the left, under the menu: what this is, and where the code is."""
    with st.sidebar:
        st.markdown("VALKYRIE follows the events of an invented game from Kafka through Spark and "
                    "dbt to this page, so that none is lost and none is counted twice, even when "
                    "parts of it are killed.")
        st.markdown(f":material/code: [The code on GitHub]({REPO})")
        if isinstance(source(), SnapshotSource):
            st.markdown("**All matches here are simulated.**")


def page(title: str, draw: Callable[[Answer], None]) -> None:
    """One page: title, strip, and then its own part."""
    st.title(title)
    try:
        about()
        answer = source().read()
    except SourceError as exc:
        st.error(str(exc), icon=":material/error:")
        return
    strip(answer)
    draw(answer)
