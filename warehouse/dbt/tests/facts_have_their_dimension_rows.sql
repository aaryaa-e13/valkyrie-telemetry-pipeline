-- Every key in a fact exists in its dimension. (No foreign keys: dbt replaces whole tables.)
select f.pick_event_id as fact, 'champion' as dimension
from {{ ref('fct_player_match') }} as f
left join {{ ref('dim_champion') }} as d on f.champion_key = d.champion_key
where d.champion_key is null

union all

select f.pick_event_id, 'player'
from {{ ref('fct_player_match') }} as f
left join {{ ref('dim_player') }} as d on f.player_id = d.player_id
where d.player_id is null

union all

select f.match_id, 'patch'
from (
    select match_id, patch_key from {{ ref('fct_match') }}
    union all
    select match_id, patch_key from {{ ref('fct_player_match') }}
) as f
left join {{ ref('dim_patch') }} as d on f.patch_key = d.patch_version
where d.patch_version is null
