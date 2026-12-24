-- The history of marts.player_flags (Phase 6b, D6b.3).
--
-- The flags are worked out again in every build, so one can come, go and come back when an old
-- match changes. Somebody may have seen it in between. Each release that changes a flag says so
-- here, once. Rows are only added. Flags that were never released leave no trace.
create table if not exists ops.flag_changes (
    change_id       bigint generated always as identity primary key,
    build_id        bigint not null references ops.builds,
    load_id         bigint not null,
    player_id       text not null,
    flagged         boolean not null,       -- the flag from this release on
    score_before    double precision,       -- at the release before; NULL: the player had no row
    score_after     double precision,       -- NULL: the player has no row any more
    matches_before  bigint,
    matches_after   bigint,
    rule_version    integer not null,
    changed_at      timestamptz not null default clock_timestamp(),
    unique (build_id, player_id)
);

-- What the newest release said about every player, to compare the next one with.
create table if not exists ops.released_flags (
    player_id     text primary key,
    n_matches     bigint not null,
    score         double precision not null,
    flagged       boolean not null,
    rule_version  integer not null
);
