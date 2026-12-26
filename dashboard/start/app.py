"""The dashboard's start: make dashboard, then http://127.0.0.1:8501

Only the menu. Each page draws the strip on top by itself, because Streamlit's test tool runs a
page without running this file again.

Not next to the folder `pages`: Streamlit would find that one by itself, and whoever opens /matches
first on a fresh server would get another menu, made of file names."""

from dashboard.show import menu

menu()
