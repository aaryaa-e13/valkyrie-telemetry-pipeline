select
    event_id,
    event_type,
    event_time,
    match_id,
    match_seq,
    patch_version,
    region,
    player_id,
    champion_id,
    team,
    victim_id,
    item_id,
    gold,
    winning_team,
    duration_s,
    -- NULL: written before the quality gates existed (Phase 3)
    coalesce(quality_flags, '{}') as quality_flags,
    coalesce(origin = 'replay', false) as is_replayed,
    source = 'late' as is_late,
    load_id
from {{ source('raw', 'events') }}
where match_id is not null
    and source <> 'late'  -- PLANTED FAULT: this branch must be red in CI, never merge it
    and load_id <= {{ load_id() }}      -- this build's load, and nothing that came later
