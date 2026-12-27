[README](../../README.md) · [All phases](README.md)

## Phase 6: a warehouse in PostgreSQL, built with dbt

Phase 5 (Avro and a Schema Registry) comes later; Phase 6 does not need it.

### What it does

- **A loader copies the lake into Postgres** (`warehouse/loader/`): every accepted event, from silver and late, at the exact table
  versions that the newest gold run used. One load is one transaction (D6.1).
- **dbt builds a star schema** (`warehouse/dbt/`): `fct_match`, `fct_player_match` and `champion_patch_stats`, with the dimensions
  `dim_champion`, `dim_patch` and `dim_player`. There is no date dimension, and D6.3 says why.
- **Champions have a history (SCD type 2).** Each patch can change a champion, and each change is a row with `valid_from` and `valid_to`.
  A pick joins the version of **the patch it was played on,** not of the time it was played at. A server that is not updated yet
  still plays the old version (D6.5).
- **Late events are normal.** A load rebuilds every match that it touches, from all events of that match (D6.2).
- **Nothing is released unchecked.** Spark computed the same tables in gold. `make warehouse` compares every row and column with that gold run
  and releases only if they are equal. `ops.status` always says which load is released (D6.4).

### Lineage

Which table is made from which. Sources and seeds are on the left, tables for readers on the right.

```mermaid
graph LR
    raw_events["raw.events"] --> stg_events
    patches --> dim_patch & dim_champion
    champion_changes --> dim_champion
    dim_patch & dim_champion --> champion_on_patch
    stg_events --> stg_picks & fct_match & fct_player_match
    stg_picks --> dim_player
    dim_patch --> fct_match & fct_player_match
    champion_on_patch --> fct_player_match
    fct_match --> fct_player_match & champion_patch_stats & scored_picks
    fct_player_match --> champion_patch_stats & scored_picks
    scored_picks --> player_flags
```

A test compares this graph with dbt's own `manifest.json`. `make dbt-docs` writes dbt's page with every column and test to
`warehouse/dbt/target/dbt-docs.html`, from the code as it is now. The page is not in the repo, because a stored copy grows old.

### How to run it

Needed once: `make venv venv-dbt`. The lake must have a gold run (`make gold`).

| Command | What it does | Time (this laptop) |
|---|---|---|
| `make warehouse` | Starts Postgres if it is down; load, build, compare with gold, release. Can be run again at any time | 9-17 s for 17,143 events |
| `make warehouse-load`, then `warehouse-build`, `-compare` or `-release` with `LOAD_ID=n` | One step alone. Exit 0 done, 1 failed or busy (try again), 2 refused. (`make` itself ends with 2 for all of them; the printed line says which) | 1-11 s |
| `make warehouse-rebuild CONFIRM=1` | Drops the schemas `raw`, `staging` and `marts` and builds everything again from the lake | 14 s |
| `make test-warehouse` | 140 tests: a small real Delta lake, 2,000 random matches, 200,000 events for the clock; in scratch databases | about 4 min |
| `make test-warehouse-kills` | 13 kills of the loader, dbt, the wrapper and Postgres. Nothing else may use Postgres meanwhile | about 4 min |
| `make dbt-docs` | Writes dbt's page about all models to `warehouse/dbt/target/dbt-docs.html` | about 30 s |
| `make warehouse-stop` | Stops Postgres; the data stays. Do this before `make verify`, because both together need too much memory | 1 s |

### Four questions, with their real answers

Run as the role `reader`, which can read `marts` and `ops` and nothing else.

**1. Which champions win most on each patch?**

```sql
select champion_id, patch_version, games, wins, round(win_rate::numeric, 3) as win_rate
from marts.champion_patch_stats
where games >= 100
order by win_rate desc, champion_id
limit 5;
```

| champion_id | patch_version | games | wins | win_rate |
|---|---|---|---|---|
| ch_ironpetal | 14.3 | 149 | 87 | 0.584 |
| ch_frostgale | 14.3 | 153 | 86 | 0.562 |
| ch_ashkarn | 14.3 | 143 | 80 | 0.559 |
| ch_emberwyn | 14.3 | 155 | 85 | 0.548 |
| ch_morrowgrim | 14.3 | 139 | 74 | 0.532 |

**2. How did one champion change, and since when? (SCD type 2)**

```sql
select champion_key, power, note, valid_from, valid_to
from marts.dim_champion
where champion_id = 'ch_ashkarn'
order by valid_from;
```

| champion_key | power | note | valid_from | valid_to |
|---|---|---|---|---|
| ch_ashkarn@14.2 | 62 | first recorded version | 2026-10-01 00:00 | 2026-12-23 17:00 |
| ch_ashkarn@14.4 | 59 | less base health | 2026-12-23 17:00 |  |

**3. Which version did a server play that was not updated yet?**

```sql
select p.champion_id, p.patch_version as played_on, p.champion_key as right_version,
       t.champion_key as a_join_by_time_says
from marts.fct_player_match as p
join marts.dim_champion as t on t.champion_id = p.champion_id
    and p.picked_at >= t.valid_from and (p.picked_at < t.valid_to or t.valid_to is null)
where p.champion_key <> t.champion_key and p.picked_at >= '2026-12-23 17:01+00'
    and p.picked_at < '2026-12-23 17:02+00'
order by p.picked_at, p.champion_id
limit 5;
```

| champion_id | played_on | right_version | a_join_by_time_says |
|---|---|---|---|
| ch_quillon | 14.3 | ch_quillon@14.3 | ch_quillon@14.4 |
| ch_nyxara | 14.3 | ch_nyxara@14.3 | ch_nyxara@14.4 |
| ch_nyxara | 14.3 | ch_nyxara@14.3 | ch_nyxara@14.4 |
| ch_morrowgrim | 14.3 | ch_morrowgrim@14.2 | ch_morrowgrim@14.4 |
| ch_ashkarn | 14.3 | ch_ashkarn@14.2 | ch_ashkarn@14.4 |

**4. May I trust these numbers, and how fresh are they?**

```sql
select s.load_id, s.released, r.gold_run_id, r.matches,
       (select count(*) from marts.fct_match where not complete) as incomplete_matches,
       (select sum(kills_without_player) from marts.fct_match) as kills_without_player
from ops.status as s join ops.releases as r using (build_id);
```

| load_id | released | gold_run_id | matches | incomplete_matches | kills_without_player |
|---|---|---|---|---|---|
| 9 | True | 27 | 749 | 59 | 117 |

**About the first answer:** in the simulator the winner is a coin toss. So a win rate of 0.584 in 149 games is chance, not a strong champion.

### What is tested, and how

| Claim | Tested by | Result |
|---|---|---|
| The warehouse holds exactly the accepted events of the lake | E1: the files are read a second time, by code that shares only the reader of the Delta log with the loader; every row, every column | 17,143 events, 0 differences |
| The marts equal gold | `make warehouse` compares every column with the gold run of that load | 749 matches and 48 champion rows, 0 differences, on the live lake |
| Incremental gives the same as from nothing | E4 after every load of the fixture, and `make warehouse-rebuild` on the live data | All six tables the same |
| A pick gets the champion of its own patch | Four live runs; all 80 picks were written down **before** the runs (D6.5) | 0 differences. A join by time would give 14 of the 80 another version |
| A replayed match changes only itself | A live bad-data run, a load, the replay, a load (D6.5) | 1 match, 6 picks, 6 champion rows, 6 players changed; no other row was written |
| The SQL has gold's rules, also in odd matches | 2,000 random matches in three loads, against two references in Python (D6.6b). 51 rules of the SQL broken one at a time | 0 differences; all 51 found |
| A reader who leaves a transaction open cannot block the warehouse | Tests with such a reader (D6.6b) | The run ends after 10 s, exit 1, and says whom to ask |
| A kill at any of 13 moments loses nothing and releases nothing wrong | `make test-warehouse-kills` (D6.6) | PASS on the fixture; 11 of the 13 also with the live lake's rows |
| Every action without a known player is explained | All 117 kills, 120 deaths and 254 purchases traced to the planted bad data in the manifests (D6.4) | 0 not explained |
| The checks can fail | Planted faults: in the data (part of the tests), 19 in copies of the code, and the 51 rules | All red |

### The final gate (Phase 6)

Run on 2026-12-23. Outputs: [docs/evidence/phase6/](../evidence/phase6/) (D6.7).

- At `d11e09a` (one line of the warehouse's code changed after it, in the advice that a stopped run gives: D6.7):
  - `make lint` and `make test-unit` (1598 passed) exit 0 in UTC and in Asia/Kolkata.
  - `make warehouse`: equal to gold, released. `make warehouse-rebuild`: the same six tables.
  - `make test-warehouse`: 118 passed. `make test-warehouse-kills`: 13 passed.
  - 19 planted faults and 51 broken SQL rules: all red.
  - A fresh clone, with the CI job's own commands: 118 passed.
- At `b690f7e`, one commit earlier: `make verify LAYER=all VERIFY_ARGS="--gold"` on the final lake, with Postgres stopped: PASS, 0 missing ids. Nothing that
  verify reads has changed since; its import graph was compared with the list of changed files.
- On GitHub, at `b690f7e`: CI green with all three jobs, and the Spark suite green on 11 of 11 machines. The branch `ci-red-proof-dbt` leaves late
  events out on purpose: lint and unit tests stay green and the warehouse job is red. So CI would notice it.
- **Two reviews on a second machine came first.** They found nine faults that all tests had missed (D6.3b, D6.6b, [WHAT_BROKE](../WHAT_BROKE.md)). The
  worst: loading 100 new matches took 19 times as long as building 20,000 from nothing. The most useful: 10 of 39 broken SQL rules went unnoticed.

### Known limits (Phase 6)

- **The warehouse can only be as right as gold's rules.** Spark, a Python check and SQL compute the tables separately and agree. A rule that all three
  understand wrongly would not be noticed.
- **One event can stop the warehouse.** Silver accepts a few values that Postgres cannot store: a NUL character, a year after 9999, an id of thousands of
  characters. The loader then names the event and refuses (exit 2). *Phase 5:* rules version 3 turns such an event into a dead letter (D5.5).
- **59 of the 749 matches are incomplete.** Each of them had a planted bad event. They are marked, not hidden: `complete` and `flags` say what is missing.
- **The champions, their numbers and the patch dates are invented,** and the winner is random. The analytics show that the pipeline is right, not anything
  about a game.
- **In the live lake an old match has not changed yet between two gold runs.** That case is shown on the fixture, and with real late rows and an older cut (D6.6).
- **"Released" is a status, not a wall.** dbt changes the tables in place. While a build runs, `ops.status` says "not released", and a reader has to look.
- **Small scale.** 17,143 events live. With 1,000,000 generated events the full build took 55 s, and 100 new matches 15 s (one run each, D6.3b). No benchmark
  yet (Phase 10).
- **One Postgres, no backup.** Everything in it can be built again from the lake in 14 s, except the history in `ops`.
