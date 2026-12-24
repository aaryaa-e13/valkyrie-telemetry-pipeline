{{ config(materialized='table') }}

select
    patch_version,
    released_at,
    lead(released_at) over (order by released_at) as replaced_at
from {{ ref('patches') }}

union all

select 'unknown', null, null
