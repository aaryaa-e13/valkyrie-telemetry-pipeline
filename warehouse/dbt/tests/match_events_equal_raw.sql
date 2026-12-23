-- Every match has as many events in fct_match as in raw.events. It finds an event that the
-- incremental step missed, for example one that came under an old load id.
select
    coalesce(r.match_id, m.match_id) as match_id,
    r.n_events as in_raw,
    m.n_events as in_fct_match
from (
    select match_id, count(*) as n_events
    from {{ source('raw', 'events') }}
    where match_id is not null and load_id <= {{ load_id() }}
    group by match_id
) as r
full outer join {{ ref('fct_match') }} as m on r.match_id = m.match_id
where r.n_events is distinct from m.n_events
