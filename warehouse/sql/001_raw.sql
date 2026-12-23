-- The warehouse's fixed part (Phase 6, D6.1). The loader runs every file of this folder before
-- each load, in name order. Every statement can run again without a change.
--   raw      what the loader copies from the lake: nothing else writes here
--   staging, marts   built by dbt
--   ops      state: which load is released
create schema if not exists raw;
create schema if not exists staging;
create schema if not exists marts;
create schema if not exists ops;

-- One row per finished load. It is written in the same transaction as the load's events.
create table if not exists raw.loads (
    load_id              bigint primary key,
    gold_run_id          bigint not null,          -- the gold run whose cut was loaded
    cut_source           text not null,
    silver_version       bigint not null,
    late_version         bigint not null,
    dlq_version          bigint not null,
    resolutions_version  bigint not null,
    silver_table_id      text not null,            -- another id = the lake was rebuilt
    late_table_id        text not null,
    silver_files         bigint not null,
    silver_rows          bigint not null,
    late_files           bigint not null,
    late_rows            bigint not null,
    loaded_at            timestamptz not null default clock_timestamp()
);

-- One row per accepted event: silver and late together. The key ends a load that would bring an
-- event twice. Not copied, because nothing here uses it: Kafka's key, topic and time, and the
-- ingest columns. They stay in the lake.
create table if not exists raw.events (
    event_id         text primary key,
    event_type       text,
    schema_version   integer,
    event_time       timestamptz,
    match_id         text,
    match_seq        integer,
    patch_version    text,
    region           text,
    player_id        text,
    champion_id      text,
    team             text,
    victim_id        text,
    item_id          text,
    gold             bigint,
    winning_team     text,
    duration_s       integer,
    quality_flags    text[],                        -- NULL: written before Phase 3; {}: no flag
    origin           text,                          -- 'replay', or NULL for the stream
    replay_id        text,
    kafka_partition  integer,                       -- with the offset: the message it came from
    kafka_offset     bigint,
    source           text not null check (source in ('silver', 'late')),
    load_id          bigint not null
);
create index if not exists events_match_id on raw.events (match_id);
create index if not exists events_load_id on raw.events (load_id);
