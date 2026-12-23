{#- The picks among some events, one row each. `events`: stg_events, or a part of it that holds whole
    matches: `player_known` counts inside a match, so half a match would give a wrong answer.
    The facts use it on the matches that they read anyway. Through stg_picks Postgres would sort
    every pick there is before it leaves out the untouched matches (F5, D6.3b). -#}
{% macro picks_of(events) -%}
select
    event_id as pick_event_id,
    match_id,
    event_time as picked_at,
    patch_version,
    player_id,
    champion_id,
    team,
    'player_id_sentinel' = any(quality_flags) as player_is_placeholder,
    coalesce(
        player_id is not null
        and not 'player_id_sentinel' = any(quality_flags)
        and count(*) over (partition by match_id, player_id) = 1,
        false
    ) as player_known
from {{ events }}
where event_type = 'champion_pick'
{%- endmacro %}
