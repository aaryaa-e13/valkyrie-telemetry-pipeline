-- No version of a champion ends before the next one begins, or ends without a next one.
select champion_key
from (
    select
        champion_key,
        valid_to,
        lead(valid_from) over (partition by champion_id order by valid_from) as next_from
    from {{ ref('dim_champion') }}
) as v
where valid_to < next_from
    or (valid_to is not null and next_from is null)
