-- The players' kills, deaths, purchases and gold, plus what no player row can hold, are the match's.
select
    m.match_id
from {{ ref('fct_match') }} as m
left join (
    select
        match_id,
        sum(kills) as kills,
        sum(deaths) as deaths,
        sum(items) as items,
        sum(gold_spent) as gold_spent
    from {{ ref('fct_player_match') }}
    group by match_id
) as p on m.match_id = p.match_id
where coalesce(p.kills, 0) + m.kills_without_player <> m.n_kills
    or coalesce(p.deaths, 0) + m.deaths_without_player <> m.n_kills
    or coalesce(p.items, 0) + m.purchases_without_player <> m.n_purchases
    or coalesce(p.gold_spent, 0) + m.gold_without_player <> m.gold_spent
