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
from {{ ref('stg_events') }}
where event_type = 'champion_pick'
