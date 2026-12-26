"""The dashboard's start: make dashboard, then http://127.0.0.1:8501

Only the menu. Each page draws the strip on top by itself, because Streamlit's test tool runs a
page without running this file again.

Not next to the folder `pages`: Streamlit would find that one by itself, and whoever opens /matches
first on a fresh server would get another menu, made of file names."""

import streamlit as st

st.set_page_config(page_title="VALKYRIE", page_icon=":material/monitoring:", layout="wide")
st.navigation([
    st.Page("../pages/champions.py", title="Champions", icon=":material/leaderboard:",
            default=True),
    st.Page("../pages/matches.py", title="Matches", icon=":material/swords:"),
    st.Page("../pages/players.py", title="Players to look at", icon=":material/person_search:"),
]).run()
