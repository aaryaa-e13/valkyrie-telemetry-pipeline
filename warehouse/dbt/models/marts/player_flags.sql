{{ config(materialized='table') }}
-- Players who get far more of their team's kills than chance gives them (D6b.2). A flag is a hint
-- for a human to look, never a verdict: a very good player looks the same.
--
-- By chance each kill of a team belongs to each of its players equally often. Over all matches of
-- a player: score = (kills - expected kills) / standard deviation of such a count.
--
-- Built new each time, from all matches. So a late or replayed event moves the score of everybody
-- it concerns, and no old flag stays by accident.

{% set share = '(1.0 / ' ~ var('flag_team_size') ~ ')' %}

with players as (
    select
        player_id,
        count(*) as n_matches,
        sum(kills)::bigint as kills,
        sum(team_kills)::bigint as team_kills
    from {{ ref('scored_picks') }}
    group by player_id
    having count(*) >= {{ var('flag_min_matches') }}
),

scored as (
    select
        *,
        team_kills * {{ share }} as expected,
        -- no kills at all: nothing unusual
        case
            when team_kills = 0 then 0
            else (kills - team_kills * {{ share }})
                / sqrt(team_kills * {{ share }} * (1 - {{ share }}))
        end as score
    from players
)

select
    player_id,
    n_matches,
    kills,
    expected::double precision as expected_kills,
    score::double precision as score,
    score >= {{ var('flag_limit') }} as flagged,
    {{ var('flag_rule_version') }} as rule_version
from scored
