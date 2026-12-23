{{ config(materialized='table') }}
-- A patch finds its champion version through its own release time.

select
    c.champion_id,
    p.patch_version,
    c.champion_key
from {{ ref('dim_champion') }} as c
inner join {{ ref('dim_patch') }} as p
    on p.released_at >= c.valid_from
    and (p.released_at < c.valid_to or c.valid_to is null)
