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
            where f.patch_key <> coalesce(d.patch_version, 'unknown')
{% endset %}

-- One row per match with at least one accepted event, complete or not. The first 17 columns are
-- gold's match_results (D3.9), by the same rules, written a third time: gold is Spark, verify's
-- check is Python. Each field is read only from the event type that owns it.

with events as (
    select *
    from {{ ref('stg_events') }}
    where true
    {{ only_touched_matches(stale) }}
),

known_players as (
    select match_id, player_id
    from {{ ref('stg_picks') }}
    where player_known
    {{ only_touched_matches(stale) }}
),

flags as (
    -- byte order, as Spark sorts: with a language's order the same flags could look different
    select
        e.match_id,
        array_agg(distinct f.flag collate "C" order by f.flag collate "C") as flags
    from events as e
    cross join unnest(e.quality_flags) as f (flag)
    group by e.match_id
),

counted as (
    select
        e.match_id,
        count(distinct e.patch_version) as n_patches,
        min(e.patch_version) as any_patch,
        count(distinct e.region) as n_regions,
        min(e.region) as any_region,
        min(e.event_time) filter (where e.event_type = 'match_start') as start_time,
        min(e.event_time) filter (where e.event_type = 'match_end') as end_time,
        count(*) filter (where e.event_type = 'match_start') as n_starts,
        count(*) filter (where e.event_type = 'match_end') as n_ends,
        max(e.duration_s) filter (where e.event_type = 'match_end') as any_duration_s,
        max(e.winning_team) filter (where e.event_type = 'match_end') as any_winning_team,
        count(*) filter (where e.event_type = 'champion_pick' and e.team = 'blue') as blue_picks,
        count(*) filter (where e.event_type = 'champion_pick' and e.team = 'red') as red_picks,
        count(*) as n_events,
        count(*) filter (where e.is_late) as n_late,
        count(*) filter (where e.is_replayed) as n_replayed,
        count(*) filter (where cardinality(e.quality_flags) > 0) as n_flagged,
        count(e.match_seq) as seq_known,
        count(distinct e.match_seq) as seq_distinct,
        min(e.match_seq) as seq_min,
        max(e.match_seq) as seq_max,
        count(*) filter (where e.event_type = 'kill') as n_kills,
        count(*) filter (where e.event_type = 'item_purchase') as n_purchases,
        coalesce(sum(e.gold) filter (where e.event_type = 'item_purchase'), 0) as gold_spent,
        -- what no player row can hold, so that players + these = the match's totals
        count(*) filter (where e.event_type = 'kill' and actor.player_id is null)
            as kills_without_player,
        count(*) filter (where e.event_type = 'kill' and victim.player_id is null)
            as deaths_without_player,
        count(*) filter (where e.event_type = 'item_purchase' and actor.player_id is null)
            as purchases_without_player,
        coalesce(sum(e.gold) filter (
            where e.event_type = 'item_purchase' and actor.player_id is null), 0)
            as gold_without_player,
        max(e.load_id) as built_load_id
    from events as e
    left join known_players as actor
        on e.match_id = actor.match_id and e.player_id = actor.player_id
    left join known_players as victim
        on e.match_id = victim.match_id and e.victim_id = victim.player_id
    group by e.match_id
),

checked as (
    select
        *,
        n_starts = 0 or n_ends = 0 as x1,
        seq_known <> n_events
        or seq_distinct <> seq_known
        or not coalesce(seq_min = 1 and seq_max = seq_known, false) as x2,
        blue_picks <> red_picks or blue_picks = 0 as x3,
        n_ends > 1 as x4
    from counted
)

select
    c.match_id,
    case when c.n_patches = 1 then c.any_patch end as patch_version,
    c.n_patches,
    case when c.n_regions = 1 then c.any_region end as region,
    c.start_time,
    c.end_time,
    case when c.n_ends = 1 then c.any_duration_s end as duration_s,
    case when c.n_ends = 1 then c.any_winning_team end as winning_team,
    c.blue_picks,
    c.red_picks,
    c.n_events,
    c.n_late,
    c.n_replayed,
    c.n_flagged,
    coalesce(f.flags, '{}') as flags,
    array_remove(array[
        case when c.x1 then 'X1' end,
        case when c.x2 then 'X2' end,
        case when c.x3 then 'X3' end,
        case when c.x4 then 'X4' end
    ], null) as x_checks,
    not (c.x1 or c.x3 or c.x4) as complete,
    c.n_kills,
    c.n_purchases,
    c.gold_spent::bigint as gold_spent,
    c.kills_without_player,
    c.deaths_without_player,
    c.purchases_without_player,
    c.gold_without_player::bigint as gold_without_player,
    coalesce(d.patch_version, 'unknown') as patch_key,
    c.built_load_id
from checked as c
left join flags as f on c.match_id = f.match_id
left join {{ ref('dim_patch') }} as d on c.n_patches = 1 and c.any_patch = d.patch_version
