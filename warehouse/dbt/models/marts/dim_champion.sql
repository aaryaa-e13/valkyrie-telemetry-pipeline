{{ config(materialized='table') }}
-- SCD2 from dates: each change opens a version, and the champion's next change closes it. Not a dbt
-- snapshot: a snapshot cannot be built again from nothing, and notes at most one new version per
-- run. Our source keeps its own history, so the same seed always gives the same table (D6.3).

select
    c.champion_id || '@' || c.patch_version as champion_key,
    c.champion_id,
    c.patch_version as first_patch,
    c.role,
    c.power,
    c.note,
    p.released_at as valid_from,
    lead(p.released_at) over (partition by c.champion_id order by p.released_at) as valid_to
from {{ ref('champion_changes') }} as c
inner join {{ ref('patches') }} as p on c.patch_version = p.patch_version

union all

select 'unknown', 'unknown', null, null, null, null, null, null
