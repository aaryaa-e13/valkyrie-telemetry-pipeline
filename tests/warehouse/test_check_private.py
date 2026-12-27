"""The privacy check for real matches reads every table of a database (DR.4). Nothing here is
real."""

from __future__ import annotations

import psycopg
import pytest

from research.real_matches.check_private import found_in, tables_of
from tests.warehouse.conftest import scratch_database

IDS = {"puuid": {"puuid-7001-0003"}, "player_name": {"777", "Zoé"}}


@pytest.mark.parametrize("cells, want", [
    ("777, 'p_000001', null, array['x']", {}),
    ("1, 'of puuid-7001-0003', null, null", {"puuid": {"puuid-7001-0003"}}),
    ("1, '777', null, null", {"player_name": {"777"}}),
    ("1, 'x', '{\"who\": \"Zoé\"}', null", {"player_name": {"Zoé"}}),
    ("1, 'x', null, array['777']", {"player_name": {"777"}})])
def test_every_kind_of_column(cells: str, want: dict[str, set[str]]) -> None:
    with scratch_database() as db:
        with psycopg.connect(**db, autocommit=True) as conn:
            conn.execute("create schema odd")
            conn.execute("create table odd.t (n integer, a text, j jsonb, l text[])")
            conn.execute(f"insert into odd.t values ({cells})")            # type: ignore[arg-type]
        texts = list(tables_of(db["dbname"]))
        assert len(texts) == 1 and "odd" in texts[0].strings
        assert found_in(texts[0], IDS) == want
