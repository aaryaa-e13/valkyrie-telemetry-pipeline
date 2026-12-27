"""Matches: pick one, and see its players and what the checks say about it."""

from typing import Any

import streamlit as st

from dashboard.numbers import NOT_KNOWN, checks_in_words, known, length, moment
from dashboard.show import page, saved_run
from dashboard.tables import Answer

NEWEST = 500                                   # so many matches in the list; the search finds all
KINDS = {"All matches": lambda m: True,
         "With a finding of the checks": lambda m: bool(m["x_checks"]),
         "With late events": lambda m: m["n_late"] > 0,
         "With replayed events": lambda m: m["n_replayed"] > 0}
TEAMS = ("blue", "red")


def label(m: dict[str, Any]) -> str:
    return (f"{moment(m['start_time'])}, {known(m['region'])}, patch {known(m['patch_version'])}, "
            f"{m['match_id'][:8]}")


def players(rows: list[dict[str, Any]]) -> list[dict[str, str]]:
    """Blue first, each team in the order of its picks."""
    first = {t: i for i, t in enumerate(TEAMS)}
    rows = sorted(rows, key=lambda p: (first.get(p["team"], 2), p["picked_at"] is None,
                                       p["picked_at"], p["champion_id"] or ""))
    return [{"Team": known(p["team"]), "Player": known(p["player_id"]),
             "Champion": known(p["champion_id"]), "Kills": known(p["kills"]),
             "Deaths": known(p["deaths"]), "Items": known(p["items"]),
             "Gold": known(p["gold_spent"])} for p in rows]


def draw(answer: Answer) -> None:
    matches = sorted(answer.rows("marts.fct_match"), reverse=True,
                     key=lambda m: (m["start_time"] is not None, m["start_time"], m["match_id"]))
    left, right = st.columns(2)
    kind = left.selectbox("Show", list(KINDS), key="kind")
    text = right.text_input("Match id, or a part of it", key="search").strip().lower()
    found = [m for m in matches if KINDS[kind](m) and text in m["match_id"].lower()]
    if not found:
        st.info("No match fits.")
        return
    by_id = {m["match_id"]: m for m in found[:NEWEST]}
    chosen = st.selectbox(f"Match (the newest {len(by_id):,} of {len(found):,})", list(by_id),
                          format_func=lambda i: label(by_id[i]), key="match")
    m = by_id[chosen]
    st.markdown(f"Match `{m['match_id']}`")
    for column, (name, value) in zip(st.columns(5), (
            ("Winner", known(m["winning_team"])), ("Length (min:s)", length(m["duration_s"])),
            ("Events", known(m["n_events"])), ("Late events", known(m["n_late"])),
            ("Replayed events", known(m["n_replayed"]))), strict=True):
        column.metric(name, value)
    if m["x_checks"]:
        counted = "It counts for the win rates all the same." if m["complete"] else \
            "It does not count for the win rates."
        st.warning(" ".join([*checks_in_words(m["x_checks"]), counted]), icon=":material/rule:")
        if saved_run():                                           # true of that run only (D9.7)
            hurt = sum(bool(x["x_checks"]) for x in matches)
            st.markdown("No event was lost: the simulator damaged 0.5 % of them on purpose, the "
                        "pipeline refused these and kept them as dead letters, and so their "
                        f"numbers are missing in {hurt:,} of these {len(matches):,} matches.")
    else:
        st.markdown(":material/check_circle: The checks found nothing wrong with this match.")
    rows = players(answer.rows_where("marts.fct_player_match", "match_id", m["match_id"]))
    st.subheader(f"{len(rows)} players")
    right = st.column_config.TextColumn(alignment="right")        # text, because of "not known"
    st.dataframe(rows, width="stretch", hide_index=True,
                 column_config={c: right for c in ("Kills", "Deaths", "Items", "Gold")})
    nobody = [(m[f"{what}_without_player"], what) for what in ("kills", "deaths", "purchases")]
    if any(n for n, _ in nobody):
        st.caption("Of nobody we know: " + ", ".join(f"{n} {what}" for n, what in nobody if n)
                   + f". Such numbers are {NOT_KNOWN} above, and not 0.")
    st.caption("A late event came after its time window had closed. A replayed one was refused "
               "first and repaired later. Both are counted.")


page("Matches", draw)
