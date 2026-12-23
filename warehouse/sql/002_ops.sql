-- Which build the marts hold, and whether it is released (Phase 6, D6.4).
--
-- dbt changes the marts in place. So a build writes its row BEFORE dbt starts: from then on the
-- marts are "in progress", until the comparison with gold is equal and the build is released.
create table if not exists ops.builds (
    build_id     bigint generated always as identity primary key,
    load_id      bigint not null,
    started_at   timestamptz not null default clock_timestamp(),
    built_at     timestamptz,                   -- dbt ended without an error, all its tests passed
    compared_at  timestamptz,
    equal        boolean                        -- the marts equal gold at this load's cut
);

create table if not exists ops.releases (
    build_id             bigint primary key references ops.builds,
    load_id              bigint not null,
    gold_run_id          bigint not null,
    silver_version       bigint not null,
    late_version         bigint not null,
    dlq_version          bigint not null,
    resolutions_version  bigint not null,
    matches              bigint not null,       -- rows compared with gold
    champion_rows        bigint not null,
    released_at          timestamptz not null default clock_timestamp()
);

-- For readers: one row about the marts as they are now.
create or replace view ops.status as
select
    b.build_id,
    b.load_id,
    r.build_id is not null as released,
    r.gold_run_id,
    r.released_at,
    (select max(l.load_id) from raw.loads as l) as newest_load,
    (select max(o.released_at) from ops.releases as o) as last_release_at
from ops.builds as b
left join ops.releases as r on b.build_id = r.build_id
order by b.build_id desc
limit 1;

-- The role for everyone who only reads: marts and ops, never raw, and no writing anywhere. It has
-- no login yet: the dashboard (Phase 9) gets a login of its own as a member of it.
-- Roles belong to the server, not to one database, so another run may create it in this moment.
do $$ begin
    create role reader nologin;
exception when duplicate_object or unique_violation then null;
end $$;
grant usage on schema marts, ops to reader;
grant select on all tables in schema marts, ops to reader;
-- dbt replaces whole tables. A plain grant goes away with the old table; this one is given to
-- every table that is created here from now on.
alter default privileges in schema marts, ops grant select on tables to reader;
-- By default everybody may create temporary tables.
do $$ begin
    execute format('revoke temporary on database %I from public', current_database());
end $$;
