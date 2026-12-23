"""Many generated events, straight into raw.events, to time the builds (Phase 6, D6.3b).

A match has 50 events: a start, 10 picks, 14 kills, 24 purchases and an end. Written by one SQL
statement, so a million rows take seconds. No lake and no loader: only the dbt models are timed."""

from __future__ import annotations

from typing import Any

import psycopg

EVENTS_PER_MATCH = 50

_EVENTS = """
insert into raw.events (event_id, event_type, schema_version, event_time, match_id, match_seq,
    patch_version, region, player_id, champion_id, team, victim_id, item_id, gold, winning_team,
    duration_s, quality_flags, kafka_partition, kafka_offset, source, load_id)
select md5(m || '-' || s)::uuid::text, kind, 1,
    timestamptz '2026-11-05 00:00+00' + make_interval(mins => m, secs => s),
    md5('big' || m)::uuid::text, s, '14.3', 'EUW',
    case when kind in ('champion_pick', 'kill', 'item_purchase') then 'p_' || (m * 7 + actor) end,
    case when kind in ('champion_pick', 'kill', 'item_purchase')
        then 'ch_' || chr(97 + (m + actor) %% 6) end,
    case when kind = 'champion_pick' then case when actor < 5 then 'blue' else 'red' end end,
    case when kind = 'kill' then 'p_' || (m * 7 + (actor + 5) %% 10) end,
    case when kind = 'item_purchase' then 'it_' || s %% 8 end,
    case when kind = 'item_purchase' then 100 + s end,
    case when kind = 'match_end' then case when m %% 2 = 0 then 'blue' else 'red' end end,
    case when kind = 'match_end' then 1200 end,
    '{}', m %% 3, m * 50 + s, 'silver', %(load)s
from generate_series(%(first)s::int, %(last)s::int) as m
cross join lateral (
    select s, (s - 2 + 10) %% 10 as actor,
        case when s = 1 then 'match_start' when s <= 11 then 'champion_pick'
            when s <= 25 then 'kill' when s <= 49 then 'item_purchase'
            else 'match_end' end as kind
    from generate_series(1, 50) as s) as e
"""
_LOAD = """
insert into raw.loads (load_id, gold_run_id, cut_source, silver_version, late_version, dlq_version,
    resolutions_version, silver_table_id, late_table_id, silver_files, silver_rows, late_files,
    late_rows)
values (%(load)s, %(load)s, 'generated', %(load)s, 0, 0, 0, 's', 'l', 1, %(rows)s, 0, 0)
"""


def note_load(conn: psycopg.Connection[Any], load_id: int, rows: int) -> None:
    conn.execute(_LOAD, {"load": load_id, "rows": rows})


def add_load(conn: psycopg.Connection[Any], load_id: int, first: int, matches: int) -> None:
    """Load `load_id`: `matches` new matches, the first one with the number `first`."""
    values = {"load": load_id, "first": first, "last": first + matches - 1}
    with conn.transaction():
        conn.execute(_EVENTS, values)
        note_load(conn, load_id, matches * EVENTS_PER_MATCH)
