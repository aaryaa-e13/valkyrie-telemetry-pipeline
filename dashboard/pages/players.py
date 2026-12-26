"""Players to look at: far more kills than chance gives, and what each release changed."""

import altair as alt
import streamlit as st

from dashboard.numbers import NOT_KNOWN, Row, histogram, known, moment
from dashboard.show import BLUE, GREY, ORANGE, limit_of, page
from dashboard.tables import Answer


def chart(steps: list[Row], limit: float | None) -> alt.LayerChart:
    """All players by score, so that one flag can be seen against everybody."""
    x = alt.X("from:Q", bin="binned", title="Score (standard deviations above chance)")
    bars = alt.Chart(alt.Data(values=steps)).mark_bar(color=BLUE, binSpacing=1).encode(
        x=x, x2="to:Q", y=alt.Y("players:Q", title="Players", axis=alt.Axis(tickMinStep=1)),
        tooltip=[alt.Tooltip("from:Q", title="Score from"), alt.Tooltip("to:Q", title="to"),
                 alt.Tooltip("players:Q", title="Players")])
    line = alt.Chart(alt.Data(values=[] if limit is None else [{"at": limit, "text": "limit"}]))
    return (bars + line.mark_rule(color=ORANGE, strokeWidth=2).encode(x="at:Q")
            + line.mark_text(color=GREY, align="left", dx=6, y=8).encode(
                x="at:Q", text="text:N")
            ).properties(height=220)


def draw(answer: Answer) -> None:
    st.markdown("**A flag is a hint, not a verdict.** It says: this player got far more of the "
                "team's kills than chance gives. A very good player looks the same.")
    flags = sorted(answer.rows("marts.player_flags"),
                   key=lambda p: (not p["flagged"], -p["score"], p["player_id"]))
    if not flags:
        st.info("No player has enough matches yet: the rule wants at least three that count.")
    else:
        limit = limit_of(flags[0]["rule_version"])
        flagged = sum(p["flagged"] for p in flags)
        for column, (name, value) in zip(st.columns(3), (
                ("Players with a flag", known(flagged)),
                ("Players with a score", known(len(flags))),
                ("Limit of the score", NOT_KNOWN if limit is None else f"{limit:g}")), strict=True):
            column.metric(name, value)
        st.altair_chart(chart(histogram(p["score"] for p in flags), limit), width="stretch")
        only = st.toggle("Only players with a flag", value=flagged > 0, key="only_flagged")
        st.dataframe(
            [{"Player": p["player_id"], "Flag": p["flagged"], "Score": p["score"], "Limit": limit,
              "Matches": p["n_matches"], "Kills": p["kills"],
              "Kills by chance": p["expected_kills"]} for p in flags if p["flagged"] or not only],
            width="stretch", hide_index=True, column_config={
                c: st.column_config.NumberColumn(format="%.1f")
                for c in ("Score", "Kills by chance")})
    st.subheader("What changed, release by release")
    changes = sorted(answer.rows("ops.flag_changes"), key=lambda c: -c["change_id"])
    if not changes:
        st.info("No release has changed a flag yet.")
        return

    def score(value: float | None) -> str:
        return NOT_KNOWN if value is None else f"{value:.2f}"
    right = st.column_config.TextColumn(alignment="right")        # text, because of "not known"
    st.dataframe(
        [{"When": moment(c["changed_at"]), "Build": c["build_id"], "Player": c["player_id"],
          "Flag": "came" if c["flagged"] else "went", "Score before": score(c["score_before"]),
          "Score after": score(c["score_after"]), "Matches before": known(c["matches_before"]),
          "Matches after": known(c["matches_after"])} for c in changes],
        width="stretch", hide_index=True, column_config={
            c: right for c in ("Score before", "Score after", "Matches before", "Matches after")})
    st.caption("Not known: the player had too few matches for a score then.")


page("Players to look at", draw)
