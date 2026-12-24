-- dim_champion leaves out a change whose patch has no release time. That must not go unseen.
select c.champion_id, c.patch_version
from {{ ref('champion_changes') }} as c
left join {{ ref('patches') }} as p on c.patch_version = p.patch_version
where p.patch_version is null
