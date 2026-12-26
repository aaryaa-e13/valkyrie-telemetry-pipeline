{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='match_id',
    on_schema_change='fail'
) }}
{%- set stale %}
            select f.match_id
            from {{ this }} as f
            left join {{ ref('dim_patch') }} as d on f.patch_version = d.patch_version
            left join {{ ref('champion_on_patch') }} as c
                on f.champion_id = c.champion_id and f.patch_version = c.patch_version
            where f.patch_key <> coalesce(d.patch_version, 'unknown')
                or f.champion_key <> coalesce(c.champion_key, 'unknown')
{% endset %}

-- One row per accepted champion_pick: one player in one match. The key is the pick's event id, not
-- match and player id: bad data can give two picks of a match the id "0" (D6.0, decision 4).
-- For such a pick the counts are NULL, not guessed.
-- champion_key is the champion as it was on the pick's own patch: not at the time of the match, and
-- not at the time the event arrived. A server that is not updated yet still plays the old patch.

with events as (
    select *
    from {{ ref('stg_events') }}
    where true
    {{ only_touched_matches(stale) }}
),

picks as (
    {{ picks_of('events') }}
),

actions as (
    select
        match_id,
        player_id,
        count(*) filter (where event_type = 'kill') as kills,
        count(*) filter (where event_type = 'item_purchase') as items,
        {{ gold_spent("event_type = 'item_purchase'") }} as gold_spent
    from events
    where event_type in ('kill', 'item_purchase')
    group by match_id, player_id
),

deaths as (
    select match_id, victim_id as player_id, count(*) as deaths
    from events
    where event_type = 'kill'
    group by match_id, victim_id
),

loads as (
    select match_id, max(load_id) as built_load_id
    from events
    group by match_id
)

select
    p.pick_event_id,
    p.match_id,
    p.picked_at,
    p.patch_version,
    p.player_id,
    p.player_known,
    p.champion_id,
    p.team,
    p.team = m.winning_team as won,
    case when p.player_known then coalesce(a.kills, 0) end as kills,
    case when p.player_known then coalesce(d.deaths, 0) end as deaths,
    case when p.player_known then coalesce(a.items, 0) end as items,
    -- no action at all is 0; an action row whose sum is NULL has a purchase without a price
    case when p.player_known and a.player_id is null then 0 when p.player_known then a.gold_spent end::bigint
        as gold_spent,
    coalesce(c.champion_key, 'unknown') as champion_key,
    coalesce(dp.patch_version, 'unknown') as patch_key,
    -- The winner comes from fct_match. If that has not read this match's newest load yet, this is
    -- NULL, the column's NOT NULL ends the build, and nothing is lost (F1, D6.3b).
    case when m.built_load_id = l.built_load_id then l.built_load_id end as built_load_id
from picks as p
inner join loads as l on p.match_id = l.match_id
left join {{ ref('fct_match') }} as m on p.match_id = m.match_id
left join {{ ref('dim_patch') }} as dp on p.patch_version = dp.patch_version
left join {{ ref('champion_on_patch') }} as c
    on p.champion_id = c.champion_id and p.patch_version = c.patch_version
left join actions as a on p.match_id = a.match_id and p.player_id = a.player_id
left join deaths as d on p.match_id = d.match_id and p.player_id = d.player_id
