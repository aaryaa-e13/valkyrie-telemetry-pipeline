{{ config(materialized='table') }}

select
    player_id,
    bool_or(player_is_placeholder) as is_placeholder,
    min(picked_at) as first_pick_at,
    max(picked_at) as last_pick_at,
    count(distinct match_id) as n_matches
from {{ ref('stg_picks') }}
where player_id is not null
group by player_id
