{{ config(materialized='table') }}
-- Win rate by champion and patch, by gold's rules (D3.9): only complete matches, and the unit is
-- a side of a match. If both teams pick a champion, that is two games and one win; the same
-- champion twice on one team is one game. A pick without a champion or a patch is left out.

with sides as (
    select distinct
        p.champion_id,
        p.patch_version,
        p.match_id,
        p.team,
        coalesce(p.won, false) as won,
        m.n_flagged > 0 as flagged
    from {{ ref('fct_player_match') }} as p
    inner join {{ ref('fct_match') }} as m on p.match_id = m.match_id
    where m.complete
        and p.team in ('blue', 'red')
        and p.champion_id is not null
        and p.patch_version is not null
)

select
    champion_id,
    patch_version,
    count(*) as games,
    count(*) filter (where won) as wins,
    count(*) filter (where won)::double precision / count(*) as win_rate,
    count(*) filter (where flagged) as games_with_flags
from sides
group by champion_id, patch_version
