"""Champions: games, wins, and the win rate with its 95 % interval."""

import altair as alt
import streamlit as st

from dashboard.numbers import Row, champions, patches
from dashboard.show import BLUE, GREY, ORANGE, page
from dashboard.tables import Answer

ALL = "All patches"
HOLDS, MISSES = "holds 50 %", "does not hold 50 %"


def chart(rows: list[Row]) -> alt.LayerChart:
    """One line per champion: a dot for the win rate, a bar for its interval."""
    data = alt.Data(values=[{**r, "about": HOLDS if r["holds_half"] else MISSES} for r in rows])
    order = [r["champion"] for r in rows]
    y = alt.Y("champion:N", sort=order, title=None, axis=alt.Axis(labelOverlap=False))
    percent = alt.Axis(format=".0%", title="Win rate, with its 95 % interval",
                       values=[i / 10 for i in range(11)])
    scale = alt.Scale(domain=[0, 1])
    colour = alt.Color("about:N", title="The interval", legend=alt.Legend(orient="top"),
                       scale=alt.Scale(domain=[HOLDS, MISSES], range=[BLUE, ORANGE]))
    shape = alt.Shape("about:N", title="The interval",
                      scale=alt.Scale(domain=[HOLDS, MISSES], range=["circle", "diamond"]))
    tooltip = [alt.Tooltip("champion:N", title="Champion"), alt.Tooltip("games:Q", title="Games"),
               alt.Tooltip("wins:Q", title="Wins"),
               alt.Tooltip("win_rate:Q", title="Win rate", format=".1%"),
               alt.Tooltip("low:Q", title="From", format=".1%"),
               alt.Tooltip("high:Q", title="To", format=".1%")]
    base = alt.Chart(data)
    half = alt.Chart(alt.Data(values=[{"half": 0.5}])).mark_rule(
        color=GREY, strokeDash=[4, 4]).encode(x=alt.X("half:Q", scale=scale))
    bars = base.mark_rule(strokeWidth=2).encode(
        y=y, x=alt.X("low:Q", scale=scale, axis=percent), x2="high:Q", color=colour,
        tooltip=tooltip)
    dots = base.mark_point(size=90, filled=True, opacity=1).encode(
        y=y, x=alt.X("win_rate:Q", scale=scale), color=colour, shape=shape, tooltip=tooltip)
    return (half + bars + dots).properties(height=130 + 22 * len(rows))


def draw(answer: Answer) -> None:
    stats = answer.rows("marts.champion_patch_stats")
    left, right = st.columns(2)
    patch = left.selectbox("Patch", [ALL, *patches(stats, answer.rows("marts.dim_patch"))],
                           key="patch")
    least = right.number_input("At least this many games", min_value=1, value=1, step=1,
                               key="least_games")
    rows = champions(stats, None if patch == ALL else patch, int(least))
    if not rows:
        st.info("No champion has that many games here.")
        return
    held = sum(r["holds_half"] for r in rows)
    st.markdown(
        "The simulator flips a coin for the winner, so no champion is really better than another: "
        f"**{held} of {len(rows)}** intervals hold 50 %, and about 95 of 100 should.")
    st.altair_chart(chart(rows), width="stretch")
    percent = st.column_config.NumberColumn(format="%.1f %%")
    st.dataframe(
        [{"Champion": r["champion"], "Games": r["games"], "Wins": r["wins"],
          "Win rate": 100 * r["win_rate"], "Interval from": 100 * r["low"],
          "Interval to": 100 * r["high"], "Holds 50 %": r["holds_half"]} for r in rows],
        width="stretch", hide_index=True,
        column_config={c: percent for c in ("Win rate", "Interval from", "Interval to")})
    st.caption("A game is one side of a complete match. If both teams pick a champion, that is two "
               "games and one win.")


page("Champions", draw)
