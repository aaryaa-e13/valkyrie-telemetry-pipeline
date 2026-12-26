-- The picks that count for player_flags, each with the kills of its team in that match.
-- Only complete matches in which all ten players are known. If a pick is missing or its id is a
-- placeholder, that player's kills belong to nobody, and the share of the others looks too high.
-- A kill without a known killer is in nobody's count and not in the team's either.
-- A real match (its code begins with rm_, research/real_matches) never counts: a flag would be a
-- hint about a real person (DR.4).

with full_matches as (
    select p.match_id
    from {{ ref('fct_player_match') }} as p
    inner join {{ ref('fct_match') }} as m on p.match_id = m.match_id
    where m.complete and left(m.match_id, 3) <> 'rm_'
    group by p.match_id
    having
        count(*) = 2 * {{ var('flag_team_size') }}
        and count(*) filter (where p.player_known and p.team = 'blue') = {{ var('flag_team_size') }}
        and count(*) filter (where p.player_known and p.team = 'red') = {{ var('flag_team_size') }}
)

select
    p.match_id,
    p.player_id,
    p.kills,
    sum(p.kills) over (partition by p.match_id, p.team) as team_kills
from {{ ref('fct_player_match') }} as p
inner join full_matches as f on p.match_id = f.match_id
