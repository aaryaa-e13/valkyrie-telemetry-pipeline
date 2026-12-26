"""The dashboard (Phase 9): three pages about the newest released warehouse.

    source.py     where the numbers come from
    postgres.py   the live warehouse, and the rule for reading: only numbers of one released build
    snapshot.py   the same tables of one release as Parquet, for a dashboard without Postgres
    numbers.py    the arithmetic and the plain words, without Streamlit
    show.py       the menu, the strip on top, and the frame that every page uses
    start/app.py  what make dashboard starts
    public/       what a hosting service would start: the snapshot only, without a database driver
    pages/        champions, matches, players
"""
