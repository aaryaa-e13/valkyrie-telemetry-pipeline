-- Every pick has exactly one champion version on its patch ("unknown" counts as one), and it is the
-- one that the fact names. Joined here again from the dates, without champion_on_patch.
select p.pick_event_id as what
from {{ ref('fct_player_match') }} as p
left join {{ ref('dim_patch') }} as d on p.patch_version = d.patch_version
left join {{ ref('dim_champion') }} as c
    on p.champion_id = c.champion_id
    and c.valid_from <= d.released_at
    and (d.released_at < c.valid_to or c.valid_to is null)
group by p.pick_event_id, p.champion_key
having count(*) <> 1 or max(coalesce(c.champion_key, 'unknown')) <> p.champion_key

union all

-- also for a champion that nobody picked: exactly one version is open
select champion_id
from {{ ref('dim_champion') }}
group by champion_id
having count(*) filter (where valid_to is null) <> 1
