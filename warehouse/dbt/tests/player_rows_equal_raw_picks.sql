-- One row in fct_player_match for every accepted pick, and none more. This table has its own
-- incremental step, so it can miss something that fct_match has.
select coalesce(r.event_id, p.pick_event_id) as pick_event_id
from (
    select event_id
    from {{ source('raw', 'events') }}
    where event_type = 'champion_pick' and match_id is not null and load_id <= {{ load_id() }}
) as r
full outer join {{ ref('fct_player_match') }} as p on r.event_id = p.pick_event_id
where r.event_id is null or p.pick_event_id is null
