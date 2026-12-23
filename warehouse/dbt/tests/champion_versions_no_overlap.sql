-- No version of a champion ends after the next one begins. (An open version that is not the last
-- one: one_champion_row_per_pick.)
select champion_key
from (
    select
        champion_key,
        valid_to,
        lead(valid_from) over (partition by champion_id order by valid_from) as next_from
    from {{ ref('dim_champion') }}
) as v
where valid_to > next_from
