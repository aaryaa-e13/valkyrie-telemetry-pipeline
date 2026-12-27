# Project VALKYRIE

[![ci](https://github.com/aaryaa-e13/valkyrie-telemetry-pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/aaryaa-e13/valkyrie-telemetry-pipeline/actions/workflows/ci.yml)
[![spark-tests](https://github.com/aaryaa-e13/valkyrie-telemetry-pipeline/actions/workflows/spark.yml/badge.svg?branch=main)](https://github.com/aaryaa-e13/valkyrie-telemetry-pipeline/actions/workflows/spark.yml)

A fault-tolerant telemetry pipeline for a fictional game, built in phases as a data engineering
portfolio project. Flow: simulator -> Kafka (Avro) -> Spark Structured Streaming -> Delta Lake
(bronze/silver/gold) -> dbt -> PostgreSQL -> dashboard.

**Status:** Phase 1 (ingestion), Phase 2 (Delta, dedupe, watermark, idempotent MERGE), Phase 3
(quality gates, dead-letter queue, replay, gold), Phase 4 (correctness under failure, shown
by chaos tests), Phase 6 (a PostgreSQL star schema with dbt), Phase 6b (a flag for players who may
cheat), Phase 7 (Airflow runs the batch steps), Phase 8 (monitoring, SLOs and alerts), Phase 5 (Avro,
a schema registry, a schema that changes) and Phase 9 (the dashboard) are complete. Phase 10 (benchmarks
and the last polish) is not finished yet.

**CI:** on every push, GitHub Actions runs `make lint` and `make test-unit` on a clean Ubuntu machine, once
in UTC and once in Asia/Kolkata time (D10.1). A third job starts Postgres and runs the warehouse's tests
(D6.4), and a fourth the dashboard's (D9.5). The whole Spark suite runs there too, on 11 machines, when
its code, its tests or its image change (D10.2). Runs against a live Kafka and Spark job (the smokes and
the chaos rounds) stay on the laptop.

Design decisions and their tradeoffs are in [docs/DECISIONS.md](docs/DECISIONS.md). Problems hit
along the way, with cause and fix, are in [docs/WHAT_BROKE.md](docs/WHAT_BROKE.md). The run
outputs behind the numbers of Phases 2 to 10b are in [docs/evidence/phase2/](docs/evidence/phase2/),
[docs/evidence/phase3/](docs/evidence/phase3/), [docs/evidence/phase4/](docs/evidence/phase4/),
[docs/evidence/phase5/](docs/evidence/phase5/),
[docs/evidence/phase6/](docs/evidence/phase6/), [docs/evidence/phase6b/](docs/evidence/phase6b/),
[docs/evidence/phase7/](docs/evidence/phase7/), [docs/evidence/phase8/](docs/evidence/phase8/),
[docs/evidence/phase9/](docs/evidence/phase9/) and [docs/evidence/phase10b/](docs/evidence/phase10b/).

## Phase 1: ingestion

This section describes Phase 1 as tagged `phase-1`. Phase 2 (next section) replaced the raw
Parquet output with Delta tables; the commands below now run the Phase 2 job.

### What it does

```
simulator --> Kafka topic `game-events` --> Spark Structured Streaming --> raw Parquet
    |          (6 partitions, key = match_id)   (10 s micro-batches)       (by ingest_date)
    +--> run manifest (ground truth: which event_ids Kafka acknowledged, and at which offsets)
```

- **Simulator** (`simulator/`): generates matches (start, champion picks, kills, item purchases,
  end) as JSON events. Generation is deterministic: the same seed gives the same events and the
  same `event_id`s. It can send as fast as possible (`backfill`, the default) or at the pace of
  the wall clock (`realtime`), and can send a share of events deliberately late.
- **Kafka**: one broker in KRaft mode, started with Docker Compose.
- **Spark job** (`streaming/raw_to_parquet.py` in Phase 1): reads the topic, parses the JSON,
  and appends every message to Parquet. Messages that do not parse are kept and flagged, not
  dropped. In Phase 2 the same job is `streaming/bronze.py` and writes a Delta table.
- **Manifest**: each simulator run writes a JSON file listing the events the broker
  acknowledged. Every check below compares the pipeline's output with this file.

### How to run it

Requirements: Docker with Compose, GNU make, and [uv](https://docs.astral.sh/uv/) for the Python
3.11 virtual environment. Developed on WSL2 with about 10 GB of memory for Docker.

```bash
make venv     # once: create .venv with pinned dependencies
make up       # start Kafka and create the topic
```

| Command | What it does | Time in Phase 1 (16 GB WSL2 laptop) |
|---|---|---|
| `make demo` | Full run with explanations: about 1,250 events through Kafka and Spark, then verified against the manifest | about 40 s |
| `make smoke` | The same check with a tiny run (10-16 events) and one `SUMMARY` JSON line | about 30-45 s |
| `make smoke-restart` | Stops Spark gracefully, sends a run while it is down, restarts it, and checks nothing was lost or read twice | about 50 s |
| `make sim-realtime` | Tiny run sent at wall-clock pace, game time 10x faster | about 15 s |
| `make sim-late` | The same with 30% of events sent deliberately late | up to 2 min |
| `make timing-check MANIFEST=manifests/run_X.json` | Reads a run back from Kafka and compares each message's Kafka timestamp with its `event_time` | a few seconds |
| `make verify MANIFEST=manifests/run_X.json` | Compares raw Parquet with one run's manifest | about 20 s |
| `make test-unit`, `make test-spark`, `make lint` | Unit tests, Spark tests (about 75 min, one JVM per test file) and linter | seconds; about 75 min for Spark |

`make help` lists every target. `make demo`, `make smoke` and `make smoke-restart` start the
Spark job themselves and use a fresh seed each time. Phase 2 times are in the next section.

### What is tested, and how (Phase 1)

Each claim is checked by a command you can run, not by reading logs.

| Claim | How it is checked |
|---|---|
| Every event Kafka acknowledged is in raw Parquet | `make smoke` / `make demo`: the set of `event_id`s in Parquet is compared with the manifest. The manifest only lists events the broker confirmed, and it is written by the simulator, so it does not depend on Kafka or Spark being correct. The check waits until Spark's committed offsets have passed the run's offsets, then requires 0 missing ids and 0 duplicate rows. |
| A graceful stop and restart loses nothing and re-reads nothing | `make smoke-restart`: the first batch after the restart must start exactly at the offsets where the job stopped, the rows read must equal the run's event count, and the Parquet row count (read from file footers, independently of Spark) must grow by exactly that count. Eight checks; a check that cannot be proven fails. |
| No event is sent before its own `event_time` | `make timing-check`: 0 events ahead (1 ms tolerance) in backfill, realtime and late runs. On a run from before pacing was added, the same check fails with every event ahead by up to 2 minutes. |
| Late events arrive out of order but are not lost | `make sim-late`, then `make timing-check` (reports out-of-order arrivals) and `make verify` (all ids present). |
| Old manifests stay readable | Manifest versions 1, 2 and 3 are all accepted; unknown versions are rejected. Real files of each version are committed under `tests/fixtures/manifests/` and tested. |
| Event identity is stable | The `event_id`s of two seeds are pinned in a unit test; pacing and lateness settings cannot change them. |

### Known limits

- **Single broker, replication factor 1.** A lost broker disk loses data. `acks=all` only means
  "the one broker has it". This is a laptop setup, not a durable cluster.
- **The raw layer keeps duplicates.** If the same event is sent twice (for example the same
  seed run twice), both copies are stored. Spark's checkpoint gives exactly-once *processing of
  Kafka offsets*; it knows nothing about two messages that carry the same event. Phase 1 is
  therefore at-least-once per event. Phase 2 is planned to make the pipeline effectively-once
  via idempotent sinks (Delta `MERGE` on `event_id`). Nothing here is claimed to be exactly-once.
  *Phase 2:* silver keeps one row per `event_id` (D2.3); bronze still keeps every message, on
  purpose.
- **Only a graceful stop is tested.** `kill -9`, a crash in the middle of a batch, a Kafka
  restart and a recreated topic are not tested yet (planned for the Phase 4 chaos tests).
  *Phase 2:* a SIGKILL at each of the four silver write boundaries and once inside bronze is
  tested (D2.6). Kafka restarts and a recreated topic are still not tested.
  *Phase 3:* also a SIGKILL after the DLQ write, at each of 3 replay steps and after each
  of the 2 gold tables (D3.10). Not tested: a `docker stop` during the job's start-up
  window (about a minute) exits 143, not 0 (WHAT_BROKE).
  *Phase 4:* also a stop during start-up, which now exits 0 (D4.3), 35 kills and stops at
  random moments (D4.7, D4.10), and eight Kafka broker stops with outages of 10-28 s (D4.8,
  D4.10). Not tested: a longer outage, a crash of the whole machine.
- **A recreated topic is refused, but only at the job's start.** The job keeps Kafka's topic ID
  beside its checkpoint and does not start on a topic with another ID (exit 2, nothing written). A
  topic that is recreated while the job runs is found at the next start. The refusal says what to do
  next; **that recovery has not been tested** (D4.9).
- **The end-to-end checks assume a single writer.** Another producer writing to the topic during
  a run makes the check stop with an error instead of giving a result (D1.16).
- **Spark's status file is not a heartbeat.** Spark 4.1.4 reports nothing while idle, so an old
  timestamp does not mean the job is unhealthy (D1.16).
- **Many small files.** A 10-second trigger writes small Parquet files; there is no compaction
  yet (D1.8). *Phase 2:* still true for the Delta tables.
- **No watermark, no late-data handling, no dead-letter queue yet.** The simulator can already
  produce late events for Phase 2 to handle. Its delays assume a 30-second watermark, which is a
  placeholder. Late events sent in `backfill` mode only test ordering; tests of dropping late
  data need `realtime` mode (D1.17). *Phase 2:* a watermark (W = 60 s) and a late table
  (D2.4); the dead-letter queue is Phase 3.
- **Small scale.** Runs so far are tens to about 1,250 events. The simulator holds a whole run
  in memory. No benchmark has been run. *Phase 10b:* runs up to 1 million messages, with numbers.
- **JSON events.** Avro and a schema registry came with Phase 5.

## Phase 2: Delta, dedupe, watermark, idempotent MERGE

### What it does

```
Kafka --> bronze   Delta, append-only, one row per Kafka message
            |
            +--> silver   Delta, one row per event_id (on-time rows)
            +--> late     Delta, rows at or behind the watermark: kept, not dropped
            +--> control  Delta, one row per silver micro-batch
```

One Spark process runs two streaming queries, each with a 10 s trigger.

- **Bronze** (`streaming/bronze.py`): the Phase 1 job, now writing an append-only Delta table.
  Each Delta commit records the query id and the batch id (`txn`), so a batch that Spark runs
  again after a crash is skipped instead of appended twice (D2.1, D2.2).
- **Silver** (`streaming/silver.py`): reads bronze as a stream. In each micro-batch it sets
  aside rows without a usable key (counted; they stay in bronze), keeps the first copy of each
  `event_id`, and writes with an insert-only `MERGE` on `event_id`: a row is inserted only if
  its id is not in the table yet. A batch that runs again, or a full re-read of bronze, adds
  nothing (D2.3).
- **Watermark** (`streaming/watermark.py`), W = 60 s, computed in the job's own code:
  wm(N) = the largest event time of the earlier batches (capped at its Kafka time) minus W. A
  row with `event_time <= wm(N)` goes to the **late** table instead of silver. Nothing is
  dropped, and silver and late never share an id (D2.4).
- **Control table**: one row per silver batch with its counts and the watermark it used,
  written once per batch (Delta `txn`). At start-up, a guard compares bronze's table and the
  control table with Spark's checkpoints and refuses to start on a mismatch (D2.2, D2.3).
- **verify** (`make verify`): compares bronze and silver ∪ late with a run's manifest, checks
  the late split, and re-checks the job's watermark bookkeeping (rules R0-R7, D2.4, D2.5).

### How to run it

`make up` first; the e2e targets start Spark themselves and use a fresh seed each time.

| Command | What it does | Writes to Kafka | Time (this laptop) |
|---|---|---|---|
| `make smoke` | Tiny run; verifies bronze and silver ∪ late; one `SUMMARY` JSON line | 10-16 events | 2.3-5.7 min |
| `make smoke-dupes` | Sends the same seed twice: bronze keeps 2 rows per id, silver 1 (the first send's) | 2 x 10-16 events | 2.6-5.4 min |
| `make smoke-restart` | Graceful stop, a run sent while Spark is down, restart: nothing re-read, skipped or stored twice | 10-16 events | 3.2-6.7 min |
| `make smoke-late` | Realtime run (4 matches, 30% of events late), judged by R1-R6 | about 250 events | 7.4-9.6 min |
| `make smoke-faults` | SIGKILL at a write boundary, then recover and judge. Default (`all`): the 4 silver boundaries and once inside bronze (D2.6). `--point after_late` or a comma list runs those; the Phase 3 points are in the Phase 3 section | about 50 events per silver point, 14 per bronze attempt | 17-20 min per silver point on Phase 3 code, 5-7 min for bronze |
| `make chaos E2E_ARGS="--round 1"` | One chaos round (1-4): ten kills and restarts at seeded random moments while events arrive, then every run is judged (D4.7) | about 70-260 messages | 22-31 min a round |
| `make chaos-broker` | Six Kafka broker stops (three `docker restart`, three SIGKILL) while events are sent and while the job reads a backlog, then every run is judged (D4.8) | about 310 messages | 32 min (one run) |
| `make chaos-gate` | The final gate's short round: five SIGKILLs of the job while events arrive, then two broker restarts while it reads (D4.9) | 268 messages | 27 min (one run) |
| `make smoke-recreate` | Deletes and recreates a scratch topic: the job must refuse it and write nothing; then what Spark does without that check (D4.9) | 33 messages, scratch topic only | 5 min (one run) |
| `make verify MANIFEST=... [LAYER=bronze\|silver\|all]` | Read-only check of one run against its manifest (Phase 3's rules and options are in the Phase 3 section) | nothing | about 5-6.5 min |
| `make timing-check MANIFEST=...` | Reads a run back from Kafka: was any event sent before its `event_time`? | nothing | seconds |
| `make faults-config-check` | Counts mentions of the fault hooks in the default Compose config (must print 0) | nothing | seconds |
| `make delta-compat` | Delta compatibility gate, checks C1-C14 | nothing | about 4 min |

Every e2e target ends with a `SUMMARY {json}` line and exits 0 on PASS (exit codes: D1.16,
D2.5, D2.6). Times are from single runs on the WSL2 laptop, not benchmarks. They vary between
runs: for `make smoke` and `make smoke-restart` the upper end is from the
final Phase 2 gate, run after `make down && make up` (so smoke also waited for Spark to start);
about 4 of its 5.7 smoke minutes were the final verify (`docs/evidence/phase2/gate/`).
The test commands and their numbers are in the Phase 3 section.

### What is tested, and how

| Claim | Tested by | Result |
|---|---|---|
| Every event Kafka acknowledged for a run is in bronze, and no Kafka message is stored twice | Every e2e run: verify against the manifest (0 missing ids) and R0 over the whole bronze table (0 duplicate `(topic, partition, offset)`) | PASS in every run in `docs/evidence/phase2/` |
| Silver ∪ late holds one copy of every acknowledged `event_id` of a run: none missing, none twice | Every e2e run: verify R1-R3. `make smoke-dupes` sends a seed twice; silver keeps the first send's copy | PASS in every run in `docs/evidence/phase2/` |
| Only very late events go to the late table | `make smoke-late`, 3 runs: R4 (late ids are all very late) and R5 (every on-time or slightly late event is in silver). 13 of 16, 14 of 14 and 13 of 17 very late events were routed, 0 slightly late (D2.5) | PASS in all 3 |
| The job follows its own watermark rule | R6a-d over every control-table batch written since slice 4, in every verify. Spark tests tamper with a copy of the tables so that each rule fails on purpose, and assert exactly which rules fail (D2.5) | PASS |
| A batch that runs again after a crash adds nothing and leaves one control row | Spark tests: a crash at each of the 4 silver write boundaries, then the re-run equals a crash-free run (D2.4). `make smoke-faults`: one SIGKILL of the whole container at each of the 4 boundaries, with the row counts, the start-up guard's state and the control row checked before and after (D2.6) | PASS, one kill per boundary; again on Phase 3 code (D3.10) |
| A SIGKILL after bronze planned a batch, before its Delta commit, loses nothing and stores nothing twice | `make smoke-faults`, inside_bronze: the first attempt hit that window; after the restart the Delta log added exactly the run's 14 rows (D2.6) | PASS once. A kill after bronze's Delta commit but before Spark's checkpoint commit was not hit live: Spark tests cover it (D2.2), and silver's `after_control` kill is the same situation for silver |
| A graceful stop and restart re-reads nothing and skips nothing | `make smoke-restart`: 11 checks, including the Delta-log row count against Spark's own count and the `txn` ids (D2.2, D2.3) | PASS |
| Start-up refuses a checkpoint that does not match its table | Spark tests create each mismatch for real: a deleted, replaced or restored table, a reset checkpoint (D2.2, D2.3) | PASS |
| The fault hooks are off in normal runs | Unit tests (inert: no env read, no marker folder), Compose isolation tests, `make faults-config-check` prints 0, and the full Spark suite ran with the hooks in place (D2.6) | PASS |
| Delta 4.4.1 works on this stack | `make delta-compat`, 14 checks (D2.1) | PASS |

**Effectively-once, not exactly-once.** Spark's checkpoint records which Kafka offsets each
micro-batch covers, so after a crash it runs the same batch again over the same offsets: that
is exactly-once *processing of Kafka offsets*. It does not stop duplicate rows: the same event
can arrive as two Kafka messages, and a batch that runs again repeats its writes. Phase 2
makes the stored result **effectively-once**: every event has a stable `event_id`, bronze skips
a batch it already committed (Delta `txn`), silver and late insert an id only if it is not
there yet, and the control row is written once per batch. The table above shows this for the
cases it lists (graceful restarts, duplicate sends, a SIGKILL at the four silver write
boundaries and once inside bronze), not for every possible failure.

### Known limits (Phase 2)

- **R4/R5 are often "not checkable".** They are judged only when no other run's rows are
  within W of the run. Back-to-back smokes and all fault runs are not isolated like that, and
  verify then prints "not checkable" instead of a verdict (D2.5). The three smoke-late runs were
  checkable.
- **Faults are injected at chosen points.** One kill at each silver write boundary and one
  inside bronze, each on a tiny run. Not tested: kills at random instants or inside one file
  write, Kafka restarts, a recreated topic, a full disk, network partitions, clock jumps,
  losing the broker's data (D2.6). *Phase 4:* kills at random instants (D4.7), Kafka
  restarts (D4.8) and a recreated topic (D4.9) are tested.
- **A silver failure also stops bronze.** Both queries run in one process; Kafka's 7-day
  retention is the buffer until the job is restarted (D2.3).
- **Batches can take longer than the 10 s trigger.** In smoke-late run 2, 9 of 25 silver
  batches took longer (the slowest 15.3 s). The first silver batch after a Spark start took
  22-23 s in the final gate. The next batch then starts later; nothing is lost (D2.4, D2.5).
- **Memory is close to the limit.** The Spark container peaked at 2.59-2.67 GiB in the
  smoke-late runs, with a 3 GiB limit. Above 2.8 GiB, smoke-late prints a `STOP (memory)`
  line and smoke-faults fails the run (D2.5, D2.6).
- **Dedupe horizon.** Two copies of one id more than 7 days apart (by `event_time`) are both
  inserted; verify reports the largest spread and says "not checkable" past 7 days (D2.3).
- **Empty leftover files.** The late and control tables collect 0-row data files that no Delta
  commit lists. Why is not known; they hold no rows and are never deleted (D2.6).
- **A recreated topic** makes R0 report false duplicates, because bronze does not store
  Kafka's topic id (D2.2). *Phase 4:* the job now refuses such a topic (D4.9).
- **Small scale.** Runs are tens to about 260 events. No benchmark yet (Phase 10).
- The Phase 1 limits on a single broker, a single writer and the status file still apply.

## Phase 3: quality gates, dead-letter queue, replay, gold

### What it does

```
Kafka --> bronze   Delta, append-only (Phase 2)
            |
            +--> silver       on-time rows that pass the hard gates (soft-gate failures flagged)
            +--> late         late rows that pass the hard gates
            +--> dead_letter  rows that fail a hard gate, with the reason (the DLQ)
            +--> control      one row per silver batch, with the cut (the versions it wrote)

dead_letter --make replay (newer rules)--> silver / late, plus a dlq_resolutions row
silver + late at a recorded cut --make gold--> gold: match_results, champion_patch_stats
```

- **Quality gates** (`streaming/gates.py`): 14 rules. A row that fails a hard rule (H1-H10)
  goes to the dead-letter table with its reason. A row that fails a soft rule (S1-S4) stays
  in silver or late with a flag (D3.4, D3.7).
- **Dead-letter queue (DLQ):** written in the same micro-batch, first: DLQ, then late, then
  silver, then the resolutions, then the cut, then the control row (D3.4, D4.5). A keyless
  row is stored by its Kafka offset, a keyed row by its `event_id`, each once
  (insert-if-absent MERGE). Since Phase 4 a valid copy that comes after a bad copy of the same id is accepted, and it resolves the DLQ
  entry; a bad copy that comes after an accepted one is only counted (D3.1, D4.5).
- **Replay** (`make replay`, D3.8): re-checks the open DLQ rows with chosen reasons under a
  newer rules version. Rows that now pass move to silver or late with `origin = 'replay'`,
  each with a resolution row. The job must be stopped, and a writer lease keeps every other
  writer out until the replay completes. The same replay id again changes nothing.
- **Gold** (`make gold`, D3.9): recomputes `match_results` and `champion_patch_stats` in full
  from silver ∪ late at the newest recorded cut. It runs in a container that can write only
  `data/lake/gold`, and refuses while a replay is incomplete.
- **Crash recovery** (D3.10): a replay or gold run killed at any step recovers by running the
  same command again. It takes the dead run's lease over only if the lease is stale: written
  on this host, its process gone, no container of the service running.
- **Maintenance** (D3.11): dated copies of the lake; OPTIMIZE (file compaction, run once and
  "not adopted": no measured gain); VACUUM of files that no commit ever listed, only with the
  owner's OK.
- **verify** adds rules R8-R14: R8 the control row's DLQ equations; R9 silver, late and the
  open DLQ rows are disjoint at the cut; R10 good data is never dead-lettered; R11 verify's
  own gate code (`streaming/oracle_gates.py`, which imports nothing from the job) re-decides
  every gate; R12 the replay audit; R13 gold against an independent recompute; R14 a valid
  copy stranded in the DLQ (D3.4-D3.9). Phase 4 adds R15: every bad copy that came first is
  resolved once, by the batch that accepted the valid copy (D4.5).

### How to run it

`make up` first. The Phase 2 commands above still apply.

| Command | What it does | Writes to Kafka | Time (this laptop) |
|---|---|---|---|
| `make smoke-bad` | Bad-data run (`simulator/config.bad.yaml`, a seed that covers every bad kind): each bad event must land where its gate says (DLQ with the right reason, or silver with the right flag), checked per gate from 5 sides; R8-R11 and R14; exit 0 PASS, 1 FAIL, 2 not checkable, 6 evidence incomplete (D3.7) | 226-247 events, 71-83 of them bad | 4.5-5.6 min |
| `make smoke-validcopy` | Phase 4 (D4.5): two runs whose bad copies are sent apart from their valid copies. `bad_first`: the DLQ entry comes first, then the valid copy is accepted and resolves it. `valid_first`: the bad copy is rejected and counted. Verify with R14 and R15 | 55-60 messages | 10.5-12.8 min |
| `make smoke-faults E2E_ARGS="--point after_silver --pair"`, then the same with `--point after_resolutions` | Phase 4 (D4.5): SIGKILL just before, then just after the resolutions write, with valid copies of dead-lettered events in the killed batch. After the restart: one resolution per event, written by the re-run in the first case and not written again in the second | about 80 messages per point | 22-23 min per point |
| `make smoke-replay` | Bad-data run, then a replay of its SEA match under rules v2 (`make replay`), with a lease probe (the job must refuse to start while the replay holds the writer lease), verify with R12 before and after, and the same replay id again (nothing may change); leaves Spark stopped (D3.8) | 224-258 events | 15-19 min (one run 29 min: its verify timed out, D3.8) |
| `make smoke-gold` | Bad-data run; gold with the job running; both lease probes; the replay of its SEA match; gold at the replay's cut, R13 after each gold run; the gold change must be exactly the SEA match; gold again is "up to date"; leaves Spark stopped (D3.9) | 248-269 events | 14.4-14.6 min |
| `make smoke-faults E2E_ARGS="--point phase3-batch"` | SIGKILL at the 10 points of D3.10: `after_dlq`, 3 replay points, 2 gold points, and the 4 silver points of Phase 2 again on Phase 3 code. Recovery is by re-running the same command, which takes the stale lease over. `--point after_dlq` or a comma list runs those | 63-64 events for `after_dlq`, 12-15 per replay point, 48-55 per silver point, 0 per gold point | 23-28 min for `after_dlq`, 8-10 min per replay point, 17-20 min per silver point, 4.5-5 min per gold point |
| `make replay REPLAY_ID=rp-1 RULES_VERSION=2 REASONS=bad_enum` | Replays the open DLQ rows with those reasons under a newer rules version: rows that now pass move to silver or late with `origin = 'replay'`, each with a resolution row. The job must be stopped; the wrapper settles a batch in flight, takes the writer lease and removes it after the replay completes. The same id again is a no-op (D3.8) | nothing | the replay job: 62-98 s |
| `make replay-unlock CONFIRM=1` | Operator action, fallback only: deletes a stale writer lease. Re-running the same replay id takes a stale lease over by itself (same host, process gone, no container of the service) (D3.10) | nothing | seconds |
| `make gold` | Recomputes the gold tables (`match_results`, `champion_patch_stats`) from silver ∪ late at the newest recorded cut, in `spark-gold` (`./data` read-only, only `data/lake/gold` writable); refuses while a replay is incomplete; "up to date" writes nothing; a crashed run is resumed at its own cut. May run while the job runs (D3.9) | nothing | the gold job: 37-55 s for a full recompute on about 11-15k silver rows, 22-23 s when up to date |
| `make gold-unlock CONFIRM=1` | Operator action, fallback only: deletes a stale gold lease (only with the owner's OK). `make gold` takes a stale lease over by itself (D3.10) | nothing | seconds |
| `make verify MANIFEST=... [LAYER=all\|gold] [VERIFY_ARGS=...]` | Adds R8-R14 (above). R12's replay audit checks only replays newer than the last verified one (`data/status/r12_verified.json`); `VERIFY_ARGS=--all-replays` re-checks every replay, `VERIFY_ARGS="--replay-id X"` one. R13 (gold) runs with `LAYER=gold` or `VERIFY_ARGS=--gold` | nothing | 726 s for `LAYER=all --gold --all-replays` over 11 replays (R12: 458 s; Phase 4's gate), 554 s over 9 (Phase 3's gate); 388 s for `--all-replays` over 3 replays (D3.8) |
| `make optimize [TABLES=silver,control] [BACKUP=label] [LAKE=copy]` | OPTIMIZE (file compaction) in `spark-batch`. The job must be stopped and caught up; the wrapper holds both leases, checks that the rows did not change and that every old version still reads, then releases them. `BACKUP=` takes a dated, sha256-checked copy first; `LAKE=` works on a copy (D3.11) | nothing | 9 min for silver and control of a copy of the live lake: the OPTIMIZEs 40 s, checking that each of 2,086 versions still reads 8 min (D10.5) |
| `make lake-backup BACKUP=label` | A dated copy of `data/lake`, `data/checkpoints` and `data/status` in `data/backup/<UTC>-label/` (file times kept, every file's sha256 checked on the copy), taken with the job stopped and both leases held (D3.11) | nothing | 7-9 s (59-61 MB, 10,183-10,359 files) |
| `make vacuum-dry [BACKUP=label]` | VACUUM DRY RUN (RETAIN 168 HOURS) of every table, compared file by file with an independent list from the Delta log and the folder; reports any listed file that a pinned cut (control, replay, gold) still reads; deletes nothing; saves the list to `data/status/vacuum-dry-*.json` with its time (D3.11) | nothing | about 2.3 min for the 10 tables (with `BACKUP=`) |
| `make vacuum CONFIRM=1 APPROVED=data/status/vacuum-dry-X.json TABLES=..` | Deletes files: only what the approved dry run listed (saved at most 24 hours ago), only on tables whose list holds orphans only, never the gold tables, never below 168 hours, never a file a pinned cut still reads (refused). Right before deleting, Delta's own DRY RUN of every table must list only approved files or orphans with 0 rows that aged since (each named); never a removed file. Then it checks every version still reads. Only with the owner's OK (D3.11) | nothing | about 42 min for 4 tables (the VACUUM job 104 s; checking every version, about 40 min) |
| `make test-unit`, `make test-spark`, `make lint` | 1490 unit tests (at `d50be50`); 298 Spark tests in 27 files (at `3a5023d`), run in the Spark image, one JVM per test file in a 4 GiB container (refuses while the Spark job runs: `make spark-stop` first); ruff | nothing | 23 s; about 3.5 h (12,465 s); seconds |

Times are from single runs on the WSL2 laptop, not benchmarks. A range covers the runs of
the slice that built the command (D3.7-D3.11, D4.5) and the runs of the final gates of Phases 3
and 4. The `after_dlq` time of Phase 3's gate leaves out about 12.5 min in which the laptop's VM
was paused (`docs/evidence/phase3/README.md`). The times of the tests and the number of Spark
tests are from Phase 4's final gate; the number of unit tests is from the commit after it.

### What is tested, and how

| Claim | Tested by | Result |
|---|---|---|
| Every bad event lands where its gate says: the DLQ with the right reason, or silver or late with the right flag | `make smoke-bad`: each run's seed is searched so that it covers every bad kind; each of the 14 gates is checked from 5 sides (manifest, tables, control row, verify's own recompute, nowhere else); R8-R11 and R14 (D3.7) | PASS in slice 2's 3 runs and in the final gate |
| Good data is never dead-lettered | R10a and R10b in every verify: a DLQ row with one of the manifest's ids, or at Kafka offsets only that run wrote, fails the run (D3.5) | PASS (R10a and R10b) in every run of the final gate |
| A valid copy is never lost silently behind a bad copy | R14 fails for every open DLQ id that has a bronze copy passing every hard rule; Spark tests for the real path, a tamper case and a negative case (D3.1) | Phase 3: detected, not repaired. **Repaired in Phase 4 (D4.5):** the valid copy is accepted and resolves the DLQ entry, also when the job is killed just before or just after it writes that resolution. PASS live (`make smoke-validcopy`; `make smoke-faults` with `--pair`, one kill per point) and in Spark tests (every order, a kill after each write) |
| A replay moves exactly the DLQ rows a newer rules version accepts, into the right table, once | `make smoke-replay`, 3 runs in slice 3 and 1 in the final gate, and R12 in every verify (R12b, g and h for the replays in scope, D3.8): verify's own gates re-decide every selected row, time travel to the replay's before and after cuts, `replay:<id>` on every commit, cuts totally ordered. Spark tests tamper with a replayed lake (T1-T8) and assert exactly which rules fail; crash-and-re-run tests at each replay step (D3.8) | PASS in runs 1-2 and in the final gate; run 3 not checkable (verify timeout), its last check PASSed in a measured re-run |
| No second writer while a replay runs | The writer lease: the job refuses to start while it exists (`make smoke-replay`'s lease probe, 3 runs in slice 3 and 1 in the final gate: exit 2, no query start) (D3.8) | PASS in all 4 |
| Gold equals an independent recompute at a recorded cut | R13 in verify: `streaming/oracle_gold.py` (stdlib, never imports the gold job) recomputes both tables from silver ∪ late at the run's recorded cut; plus the run audit, the cut, the counts and the txn of every gold version. A hand-written corpus (mirror picks, missing picks, two ends, late and replayed rows) checks both; Spark tests tamper with gold (T1-T7) and assert exactly which parts fail (D3.9) | PASS on the live lake and after each of the 4 gold runs in 2 × `make smoke-gold` |
| A replay changes gold by exactly the replayed match | `make smoke-gold`, 2 runs: complete matches +1 (the SEA match only), each of its 6 sides +1 game in the champion stats, every other row identical (D3.9) | PASS in both |
| A replay or gold run killed at any step recovers by running the same command again, and ends exactly as a crash-free run | `make smoke-faults E2E_ARGS="--point phase3-batch"`: SIGKILL of the container after each replay step (`started`, data, resolutions) and after each gold table; while down the lease blocks gold (and the job, after the data step); the re-run takes the dead run's lease over (same host, pid dead, no container of the service; the old lease kept), resumes, and the counts, versions and txns are the planned exact ones; R12 / R13 PASS (D3.10) | PASS, one kill per point, 0 lease deletions |
| A kill right after the DLQ write loses nothing and writes nothing twice; gold never sees a killed batch | `make smoke-faults`, `after_dlq`: while down the DLQ holds exactly the batch's bad rows (13 in slice 5, 12 in the final gate); `make gold` while down pins to the previous batch's cut; after the restart the DLQ gets no new commit and the control row says the rows were already there; gold then holds the good runs and not the bad one (D3.10). The same gold-while-down check at `after_late`, with late rows already beyond the cut | PASS (slice 5 and the final gate) |
| Gold never runs during an incomplete replay, and never twice at once | The wrapper does not start while `writer.lease` exists (probe: exit 2, 0 versions; since D7.2b exit 1, "busy", while the replay is at work, and 2 after its crash) and the gold job refuses while a replay has no `completed` row; `gold.lease` (O_EXCL) stops a second gold run (D3.9) | PASS (Part A and both smoke-gold runs) |
| OPTIMIZE leaves the content unchanged | On a scratch copy, then live: rows equal both ways (`EXCEPT ALL`), and every version still reads with the count the log gives (D3.11) | PASS for silver and control. Not adopted: no measured gain; kept, since the content is identical |
| VACUUM deletes only approved files that no commit ever listed, and every version still reads | The 6a VACUUM: an approved dry run at most 24 h old; checks under both leases; Delta's own DRY RUN right before the delete; then every deleted file checked against the list and every version read again (D3.11) | PASS: 301 files deleted in 4 tables, exactly the approved list; 0 mismatches over every version |

### The final gate (Phase 3)

Run on 2026-12-16 at `393f6b6`, after `make spark-stop && make down && make up`, with a
clean `git status`. Outputs: [docs/evidence/phase3/gate/](docs/evidence/phase3/gate/)
(D3.12).

- `make lint` and `make test-unit` (1006 passed) exit 0; a fresh clone at the same commit
  passes both too.
- `make test-spark`: 248 tests in 22 files, each file in its own JVM, all passed, with 0 OOM
  kills and 0 swap, in 9,027 s. A test container's anon memory reached at most 3.595 GiB of
  its 4 GiB limit.
- One live batch, every run PASS: `make smoke`, `make smoke-bad`, `make smoke-replay`,
  `make smoke-late`, `make smoke-faults E2E_ARGS="--point after_dlq"`, then `make gold`.
  787 events sent to Kafka in all.
- One verify on the final lake, `LAYER=all VERIFY_ARGS="--gold --all-replays"` on
  smoke-late's manifest: PASS. R12: all 9 parts 0 over all 9 replays. R13: all 7 parts 0.
- **R4/R5 for the gate are smoke-late's own verdicts:** PASS, isolated (margin 1,018 s). The
  final verify says "not checkable" for them, because the fault run after smoke-late sent
  events inside smoke-late's window. D2.5 makes the run's own verify the verdict that counts.
- The job's memory: container peak at most 2.417 GiB of 3 GiB (smoke-late), GC at most
  0.99 % of uptime; no OOM kill and no swap in any container. `make faults-config-check`
  prints 0.

**Effectively-once, extended to the new writes.** Phase 3 keeps the Phase 2 claim. A DLQ
row is inserted only if its key (Kafka offset or `event_id`) is not there yet. A replay's
rows and resolutions are insert-if-absent, so the same replay id again changes nothing.
Each gold table write carries a `(gold, run id)` txn, so a resumed run skips a table it
already wrote. The tables above show this for the cases they list (a kill after the DLQ
write, after each replay step and after each gold table), not for every failure. It is
effectively-once via idempotent sinks, not exactly-once.

### Known limits (Phase 3)

- **`make demo` can fail R4/R5 with nothing lost.** A backfill run's labels (on time,
  slightly late, very late) hold only if the run spans less than the watermark delay
  W = 60 s. A demo run spans up to about 50 min and is sent while the job runs, so Kafka can
  split it over several silver batches. An earlier batch then moves the watermark past the
  run's own older events, which are routed late (as R6a requires) although labelled on
  time. On an isolated demo run (for example on a fresh lake) verify then fails R4/R5;
  the other rules are not affected. `make smoke` stays below W by construction (at most
  48 s) (D3.11). **Fixed in Phase 4 (D4.2):** R4/R5 are now judged only where the labels
  hold: all the run's rows came in one silver batch, or its own span is under W, or the job
  kept up (each keep event's batch started less than W after it). A demo run that spans
  more than W over several batches is reported "not checkable: labels may not hold", with
  its R4/R5 counts, instead of FAIL.
- **A valid copy behind a bad copy is detected, not repaired** (D3.1). If the first copy of
  an id fails a hard gate and a later copy is valid, the valid copy is not inserted, and
  R14 fails the run. Phase 3's simulator cannot produce the case. **Repaired in Phase 4
  (D4.5):** the valid copy goes to silver or late and resolves the DLQ entry.
- **A stop during the job's start-up is not graceful.** The job installs its SIGTERM
  handler only after both queries start, about 40-60 s after the process starts. A
  `docker stop` before that ends it with exit 143. On a lake that resumes, nothing is
  written (seen once in slice 5); on a fresh lake it was not tested (WHAT_BROKE). **Fixed in
  Phase 4 (D4.3):** such a stop exits 0, also on a fresh lake, except in the first 0.1 s or so.
- **Old versions and maintenance** (D3.11):
  - Silver and control were OPTIMIZEd on 2026-12-11. The files OPTIMIZE replaced are still
    on disk: VACUUM, as built, deletes only files that no commit ever listed. A VACUUM that
    deleted them (possible from 2026-12-18) would end time travel to every version before
    the OPTIMIZE, and R12 would say "not checkable" for replays with older cuts.
  - Gold's overwritten files stay: gold is never vacuumed in Phase 3. Nothing in the code
    reads old gold versions.
  - Delta's log cleanup may delete commit files older than 30 days (its default) from
    2026-12-19, when a writer writes a checkpoint. It was never seen here. Some of the
    project's own log readers (row counts from the log, txn checks such as R12h and R13g)
    read the JSON commit files and would then under-count without an error. **Fixed in Phase 4
    (D4.1):** the cleanup is off on every table, and those readers fail loudly on a gap.
- **Silver batches often take longer than the 10 s trigger in realtime runs.** In the final
  gate's smoke-late, 20 of 21 silver batches did (median 11.8 s). The next batch then starts
  later; nothing is lost.
- **Memory is still close to the limits.** In the final gate the job peaked at 2.417 GiB of
  its 3 GiB limit, and a Spark test container's anon memory reached 3.595 GiB of its 4 GiB
  limit (`test_late_routing.py`). The job's memory line stops a run above 2.8 GiB (D3.8).
- **Small scale.** Runs send 12 to 269 events each, and the lake holds about 12k silver
  rows. No benchmark yet (Phase 10).

## Phase 4: correctness under failure

### What it does

Phase 4 breaks the pipeline on purpose and compares the result with what was sent. The flow and
the tables are those of Phase 3.

- **Chaos rounds** (`e2e/chaos.py`, `e2e/chaos_broker.py`): the job is killed at random moments,
  and Kafka is stopped, while events are sent and read. The moments come from seeds that were
  fixed before the rounds ran. Every run is then judged twice: by `make verify`, and by a count
  from the Delta logs that does not use Spark (D4.7, D4.8).
- **Harder input** (`simulator/`): duplicates, a shuffled send order, and bad copies of good
  events. The manifest lists every one of them (D4.4).
- **A valid copy after a bad copy of the same event** is now accepted, and it resolves the
  dead-letter entry (D4.5).
- **A stop during the job's start-up** now exits 0 (D4.3).
- **A recreated Kafka topic** is refused at the job's start. Spark alone does not notice it and
  can skip messages without an error (D4.9).
- **Delta's log cleanup is off** on every table, because the audits read each log from version 0.
  The job, gold and replay refuse to start on a table without this setting (D4.1).
- **R4 and R5 are judged only where the labels hold** (which event should count as late). Before,
  a long run could fail them with nothing lost (D4.2).

### How to run it

The chaos commands are in the Phase 2 table and the valid-copy commands in the Phase 3 table.
Phase 4 also adds:

| Command | What it does | Writes to Kafka | Time (this laptop) |
|---|---|---|---|
| `make smoke-mixed` | A smoke with about 30 % duplicates and a 5 s shuffle: bronze must hold one row per message, silver one row per event (D4.4) | 15 messages | 4.7-5.2 min |
| `make smoke-stop` | Stops the job at 8 moments of its start-up; each stop must exit 0 and change nothing. `E2E_ARGS="--at 5,20,30"` chooses the moments; `E2E_ARGS="--fresh"` uses an empty scratch lake. Run `make spark-stop` first (D4.3) | nothing | 4.6 min for 8 stops, 1.6 min for 3 |
| `make log-check` | Read-only: does every table still have all its log commits, and is the cleanup off? (D4.1) | nothing | seconds |
| `make log-protect CONFIRM=1 BACKUP=label` | Turns the cleanup off on tables made before Phase 4, after a checked copy. Needed once; new tables have it from the start (D4.1) | nothing | about 1 min |
| `make <target> NMT=1` | Also records the JVM's memory outside the Java heap (D4.6) | as the target | as the target |

### What is tested, and how

| Claim | Tested by | Result |
|---|---|---|
| Kills of the job at random moments lose nothing and store nothing twice | `make chaos`, rounds 1-3: 25 SIGKILLs and 5 graceful stops. `make chaos-gate`: 5 more SIGKILLs. 20 of the 35 hit a silver batch in progress, 8 a bronze batch (D4.7, D4.10) | Every id once after every round. Rounds 1, 2 and the gate's PASS. **Round 3 is recorded as FAIL:** its data checks passed, then the harness crashed on an empty file that a kill had left. The harness is fixed; the round was not run again |
| A Kafka broker stop loses no acknowledged message | `make chaos-broker`: 3 SIGKILLs and 3 restarts of the broker. `make chaos-gate`: 2 more restarts. Each run is read back from Kafka and compared with the manifest and the lake (D4.8, D4.10) | PASS: 577 messages acknowledged, 577 in Kafka, 577 in bronze. Three of the eight stops came while the job was reading a batch |
| Duplicates and a shuffled order change nothing in silver | `make smoke-mixed`, 2 runs (D4.4); the long chaos runs also send 5 % duplicates | PASS |
| A valid copy after a bad copy is stored once and resolves the dead-letter entry, also across a kill | `make smoke-validcopy`, 2 runs; `make smoke-faults` with a kill just before and just after the resolutions are written; Spark tests for every order (D4.5) | PASS |
| A stop during start-up exits 0 and writes no events | `make smoke-stop`: 11 stops on the live lake, 4 on a fresh one (D4.3) | PASS in all 15; the live lake's tables and checkpoints did not change |
| A recreated topic is refused with nothing written | `make smoke-recreate`, on a scratch topic (D4.9) | PASS: exit 2, 0 of 48 files changed. With the check turned off, Spark skipped 13 messages without an error |
| Delta deletes no log commit that an audit needs | Spark tests that age a log and let Delta clean it, with and without the setting; `make log-check` (D4.1) | PASS: 10 of 10 tables complete and protected |
| The chaos judge notices a fault | `tests/chaos/`: a lost event, duplicates and a refused restart are planted in rounds that would pass (D4.7) | PASS: each one fails the round |

### The final gate (Phase 4)

Run on 2026-12-22 and 23 at `f404148`; the last code commit is `3a5023d`. Outputs:
[docs/evidence/phase4/](docs/evidence/phase4/) (D4.10).

- `make lint` and `make test-unit` (1489 passed) exit 0, also in a fresh clone.
- `make test-spark`: 298 tests in 27 files, all passed, with 0 OOM kills and 0 swap, in 12,465 s. A
  test container's anon memory reached at most 3.622 GiB of its 4 GiB limit. The suite ran on the
  code of `3a5023d`; only docs and unit tests changed after it.
- One live batch: `smoke`, `smoke-dupes`, `smoke-mixed`, `smoke-restart`, `smoke-late`,
  `smoke-validcopy`, `smoke-stop`, `smoke-faults` (2 points), `chaos-gate`, `smoke-bad`,
  `smoke-replay`, then `make gold`: 1,233 messages, 8 SIGKILLs of the job, 2 restarts of Kafka.
- **It took three starts,** because Claude Code's own gate script was wrong twice; no check of the
  pipeline failed (D4.10, [WHAT_BROKE](docs/WHAT_BROKE.md)).
- One verify on the final lake, `LAYER=all VERIFY_ARGS="--gold --all-replays"`: PASS. R12: all 9 parts
  0 over all 11 replays. R13: all 7 parts 0.
- **R4/R5 for the gate are smoke-late's own verdicts:** PASS, isolated (margin 391 s). The final
  verify cannot judge them, because its run has bad data on purpose.
- The job's memory: container peak at most 2.464 GiB of 3 GiB (`smoke-validcopy`), heap at most
  1.046 GiB; no OOM kill and no swap in any container. `make faults-config-check` prints 0.
- **After the gate, only `docs/`, `README.md` and `tests/` changed.** On a second computer two unit
  tests failed: they passed only on a machine set to UTC. The tests' fakes were wrong, not the
  harness (WHAT_BROKE). There are 1490 unit tests now, and they pass in three time zones, also in a
  fresh clone. The gate still counts, because no file that a live run or a Spark test loads has
  changed: the import graph shows it (D4.10).

**Effectively-once, under failure.** Phase 4 changes how the claim is tested, not the claim. After a
crash a batch runs again, and the sinks ignore what they already hold. The table above shows this for the
cases it lists, not for every failure. It is effectively-once via idempotent sinks, not exactly-once.

### Known limits (Phase 4)

- **Random kills cover the moments they hit,** not every instruction. One case has a Spark test only:
  a kill between the silver write and the resolutions, for a valid copy that goes to silver. Live, it
  was shown for valid copies that go to late (D4.7).
- **Kafka is one broker.** An acknowledged message is in Linux's page cache (memory of the operating
  system, not of the broker), and maybe not yet on disk. That is why a killed broker loses nothing. A
  crash of the whole machine could lose it, and is not tested. The longest outage tested is 28 s. No
  outage ended the job, so its restart after one is tested with fakes only (D4.8).
- **A stop in the first 0.1 s or so of a start still exits 143, not 0.** Python has not yet installed
  the job's stop handler then. Nothing has started by that time, so nothing is written (D4.3).
- **The topic is checked only when the job starts,** and the recovery after a refusal is not tested
  (D4.9).
- **`make demo` gets no R4/R5 verdict** when its run spans more than 60 s over several batches: "not
  checkable", with the counts. The other rules still judge every row (D4.2).
- **The Delta logs only grow.** Bronze's log is about 35 MB after 590 commits. A production system
  would keep the cleanup on, with a retention that fits its audits (D4.1).
- **Kills leave files behind** that no table uses: small data files, some of them empty, and four
  temporary log files. They stay until a VACUUM with the owner's OK (D3.11, D4.7).
- **The job's memory has room again, measured for an hour at a time.** It had reached 2.891 of 3 GiB in Phase 8's two hours of steady work (D8.5). With a smaller heap and fewer memory pools of the C library it is 2.35 GiB
  at most, with Avro (D5.2). The part that was in no counter (D4.6, D4.8) was mostly those pools. No run was longer than an hour, and a smoke run is still stopped above 2.8 GiB.
- **R4/R5 on a run in many batches assume one clock** for the simulator, Kafka and Spark. That holds
  on one laptop (D4.2).
- **Small scale.** A smoke or a chaos round sends up to about 310 messages, `make demo` about 1,250
  events (1,228 in D4.2's run), and the lake holds about 15k silver rows. No benchmark yet (Phase 10).

## Phase 5: Avro, a schema registry and a schema that changes

**Read this first:**
- **Old and new messages lie in the same topic and in the same tables.** The JSON reader stays for good, because bronze and the dead letters keep the JSON of the past.
- **The registry must run while something is sent and when the job starts,** not in between.
- **Event version 2 and rules version 3 belong together.** `make up` writes both into a new `.env`. Rules version 1 and 2 refuse event version 2, and the default without a `.env` is the old pair.

### What it does

- **Events travel as Avro:** a zero byte, the number of the schema (4 bytes), the event. JSON never starts with a zero byte, so old and new messages lie in the same topic and the job reads both (D5.3).
- **The schemas are in git** (`common/schemas`), and one command puts them into the registry. The simulator only asks: a sender that registers what it sends would make the rule worthless.
- **The rule: every version can read every other one.** So only optional fields can come or go. `kill` got `assists` (version 2). A version 3, with `gold` as a text, is refused by the registry, and nothing of it reaches Kafka.
- **The job asks the registry once, at its start,** and keeps the answer beside its checkpoint. A registry that dies later does not disturb it (D5.4).
- **A number that the job does not know loses nothing.** The message waits as a dead letter with its bytes. Restart the job, then `make replay`, and the event goes where it belongs.
- **A number that means another schema now is refused** (exit 2, nothing written). Reading on would give wrong values without any error.
- **Rules version 3 stops what the warehouse cannot hold** (a NUL character, a key over 200 characters, gold over 10^12). Before, one such event blocked the whole load (D5.5).
- **`make verify` reads the bytes with another library** than the job does, and compares every event (rule R16).

### What it showed (live, 25 December 2026)

| Promise | How it was tested | Result |
|---|---|---|
| Old rows stay as they are | the new code started on tables with 25,897 messages | four tables got new, empty columns; every old data file is still there, all 5,560 data files of the backup were still in the lake, byte for byte |
| No event is lost or counted twice while the format and the schema change | seven runs, ten SIGKILLs while version 1 ended and version 2 began | all 1,628 events exactly once, 29 duplicates dropped |
| The job does not need the registry while it runs | SIGKILL for the registry, then Kafka away for 33 s | the job read on, with no new start |
| A schema that would break readers never gets in | version 3, `gold` as a text | refused (409), nothing of it in Kafka |
| Damaged bytes are found | 44 messages damaged on purpose | 44 dead letters: 20 `bad_avro`, 24 `unknown_schema_id` |
| Gold and the warehouse go on | both ran after it | gold run 33 and build 21 agree, and are released |

On topics of their own: 9 events of version 2 that came before the job knew their number waited as dead letters, and a replay healed all 9 (`make smoke-avro`). And 1,500 odd messages from a fixed seed each end in exactly one place (`tests/spark/test_odd_messages.py`).

### How to run it

| Command | What it does |
|---|---|
| `make registry-up`, `make registry-stop` | the registry on http://127.0.0.1:8081, with our schemas |
| `make sim-tiny` | sends Avro. `SIM_MESSAGE_FORMAT=json` in front of `make` sends JSON and needs no registry |
| `make test-registry` | the real registry: versions 1 and 2 accepted, 3 refused, one message there and back, and one that cannot write is not "healthy" |
| `make smoke-avro` | about 20 minutes on a topic of its own: both formats mixed, a new version, a registry that dies, Kafka away. It stops Kafka for a while, so the live job must be stopped |
| `make chaos E2E_ARGS="--round 7"` | about 40 minutes on the live topic: ten kills while the sender changes from version 1 to 2. It needs rules version 3 |

**A new schema version, in this order:** register it, restart the job, then send. The wrong order costs a replay and loses nothing.

### Known limits (Phase 5)

- **The registry is one copy without a login,** open on this laptop only.
- **`assists` ends in silver.** Gold and the warehouse do not use it yet.
- **There is no way back to the code before Phase 5.** It would turn every Avro message in the topic into a dead letter.
- **Four smoke tests need the old pair** (`smoke-bad`, `smoke-replay`, `smoke-gold`, `smoke-faults`): they plant a match from a region that only rules version 1 refuses. They set it by themselves, and the job
  keeps it until the next `make spark-up` (D5.8). The test of the alert `StaleLease` needs it too, but does not set it: put `QUALITY_RULES_VERSION=1` in front of `make`.
- **`make smoke-late` can end without a verdict on a lake with many small files.** The test judges late events only if each event reached its batch within 60 s. With 748 files in silver one waited 61.7 s; after `make optimize` (22 files) the test passed, with 57.1 s. No event was lost in either (D5.8).
- **Not shown:** Avro over days, a registry with more than one copy, a sender that is not ours.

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

Run on 2026-12-23. Outputs: [docs/evidence/phase6/](docs/evidence/phase6/) (D6.7).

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
- **Two reviews on a second machine came first.** They found nine faults that all tests had missed (D6.3b, D6.6b, [WHAT_BROKE](docs/WHAT_BROKE.md)). The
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

## Phase 6b: a flag for players who may cheat

**Read this first:**
- **The cheaters are invented,** by the same author as the honest players. The numbers show that the measuring works, not that the rule would work in a real game.
- **A very good player looks the same as a cheater.** With 1 of 10 honest players simply better, 3 of 183 of them were flagged. A flag is a hint for a human, and
  nothing here acts on it.
- **Gold has no flags, so `make warehouse` does not check them** when it compares the marts with gold. What checks them: scores worked out by hand, a second
  calculation in plain Python, and a forecast of every row for the live run.

### What it does

- **The simulator can cheat** (`cheater_fraction`, off by default): a cheater takes over some of the kills of their own team. Only the run's manifest says who did
  (D6b.1).
- **The rule** (`marts.player_flags`): by chance each of five players gets one fifth of the team's kills. The score says how many standard deviations a player is
  above that, over all complete matches. 4 or more, in at least 3 matches, is a flag (D6b.2).
- **The history** (`ops.flag_changes`): one row for each flag that came or went, written in the same transaction as the release (D6b.3).

### How well it does

Fixed before the model existed: at least 65 % of the cheaters found, at most 0.2 % of the honest players flagged. Seeds 101 to 110 were used for one measurement
only (D6b.4b).

| Matches per player | Cheaters found | Honest players flagged |
|---|---|---|
| about 10 | 91 of 120 (75.8 %) | 0 of 1,880 |
| about 20, and 1 of 10 honest players is better | 119 of 120 (99.2 %) | 3 of 1,880, all three of the 183 better ones |

"0 of 1,880" does not mean "never": up to about 0.16 % would still fit.

**One live run** through Kafka, Spark and gold (seed 611: 200 matches, 5,372 messages, 200 players, 8 cheaters). Every row of `player_flags` and 19 row counts were
written down before the first message was sent, and all of them were right: 228 of 228 rows, 19 of 19 counts. 5 of the 8 cheaters were flagged and none of the 192
honest players; the three who were missed have scores of 2.8, 3.0 and 3.8 ([evidence](docs/evidence/phase6b/), D6b.5).

### How to run it

| Command | What it does |
|---|---|
| `python -m simulator.main --config simulator/config.cheat.yaml` | sends 200 matches with 8 cheaters to Kafka |
| `make gold`, `make warehouse` | the flags are built with the other tables |
| `python -m tests.warehouse.measure_flags 1-10` | the measurement, in scratch databases, without Kafka and Spark |

### The final gate (Phase 6b)

Run on 2026-12-24 at `94abaaf`, the last commit that changes code or tests. Outputs: [docs/evidence/phase6b/](docs/evidence/phase6b/).

- `make lint` and `make test-unit` (1618 passed) exit 0 in UTC and in Asia/Kolkata.
- `make test-warehouse`: 140 passed. `make test-warehouse-kills`: 13 passed.
- 27 planted faults, all red: 20 in the flags, their history and the measurement, 7 in the simulator and the manifest.
- `make verify LAYER=all VERIFY_ARGS="--gold"` after the live run, with Postgres stopped: PASS, 0 missing ids.
- On GitHub, at `906a8b4`: 14 of 14 jobs green. After it only one test, the docs, and `make dbt-docs` instead of a stored page have changed; nothing under
  `streaming/`, `common/`, `simulator/`, `docker/` or `requirements/`.

### Known limits (Phase 6b)

- **One kind of cheating.** A cheater who does something else than take kills is not seen.
- **Few matches, few answers.** 561 matches of the live lake are not scored: they are incomplete, or do not have five known players on each side. Players with fewer
  than three scored matches get no flag.
- **The forecast uses the same SQL as the live run.** It shows that nothing is lost or changed on the way through Kafka, Spark and Delta. That the rule itself is
  calculated correctly is shown by the hand-made scores and the second calculation.
- **The numbers in the section on Phase 6 are from before this run.** The lake had 749 matches then and has 949 now.

## Phase 7: Airflow runs the batch steps

**Read this first:**
- **For one pipeline on one laptop a systemd timer would be enough.** Airflow is here because a team with many pipelines needs one place to see them, and because a run that was killed
  then shows which step it was.
- **It runs only while the laptop is on, awake, and logged in.** Phase 8's monitoring sees an Airflow that is down, but it runs on the same laptop: when the laptop sleeps, nobody notices.

### What it does

- **One DAG, `gold_warehouse`:** gold, load, build, compare, release, every night at 03:00 UTC. Each step is a command that also works without Airflow (D7.2).
- **Correctness is in the commands, not in Airflow.** They refuse, they hold their own locks, and only a build that was found equal to gold is released. Airflow adds the order, the tries, the
  history and the page.
- **"Busy" and "refused" are two answers.** Somebody else at work: exit 1, tried again after a minute. A mistake that trying again cannot heal: exit 2, never tried again (D7.2b).
- **A killed step leaves nothing at work:** its processes die with it, and the next try stops the container of a dead gold run (D7.2c, D7.4b).
- **A step and `make verify` never run side by side,** because together they need more memory than the laptop has (D7.4).

![The runs in Airflow's page](docs/evidence/phase7/page-1.png)

### How to run it

| Command | What it does |
|---|---|
| `make venv-airflow` | once, after `make venv venv-dbt`: installs Airflow in an environment of its own |
| `make airflow-up` | starts it on http://127.0.0.1:8080 and says where the password is. The DAG is off at first |
| the switch next to the DAG's name | turns it on. **One run starts at once,** for the last 03:00 that was missed |
| `make airflow-status`, `make airflow-stop` | is it running, how much memory; stop it with everything that it started |
| `make test-airflow` | tests of the DAG itself, in seconds, without a running Airflow |
| `make test-airflow-runs`, `make test-airflow-kills` | the tests with a real Airflow, on the test lake (about 3 and 29 min) |

### What is tested, and how

18 cases on a real Airflow, on the test lake. After each one: the marts equal an undisturbed build, row by row, one row per load, and never two builds at once (D7.3).

| What is killed in the middle of a build | Healed after (lowest and highest of all green runs) |
|---|---|
| Airflow's supervisor of the task, the task, our command, or dbt | 71 to 74 s, 60 s of them our pause between two tries |
| the scheduler | 75 to 76 s; the whole scheduler service: 50 to 51 s |
| Postgres | 12 to 37 s after it is back. The scheduler gives up while its database is gone, and how soon systemd brings it back is luck |
| nothing, but the laptop sleeps for 90 s | 12 to 73 s after it wakes |
| everything at once, then the documented start commands | 14 to 42 s after Airflow is up again; 39 to 88 s when the API server is the last to be ready (D7.3b) |

**On the live lake** (D7.5), each time with the expected numbers written down before: one run by the schedule, one by hand, and one whose gold task got SIGKILL in the middle of the work. That one
healed by itself in 3 min 47 s, with one new gold run and not two. Afterwards the marts were equal to gold, and `make verify --gold` passed. The DAG is switched off again.

![The killed run: gold needed two tries](docs/evidence/phase7/page-2.png)

### The final gate (Phase 7)

At `9dc9c56`, 24 December 2026 (`docs/evidence/phase7/gate/`):

| Check | Result |
|---|---|
| Lint; unit tests in UTC and in Kolkata time | ok; 1678 passed in both |
| DAG tests; real DAG runs | 14 passed; 9 passed |
| Warehouse tests | 146 passed |
| All 18 kills in one go | 18 passed, 29 min |
| The lease's four Spark test files | 48 passed, at `0f2edde`: nothing under `streaming/` changed after it |
| A fresh clone, with the commands of this README only | exit 0 at every step; 1678, 14 and 9 tests passed; Airflow up and down again. The Python packages came from this laptop's cache |

The live runs were made at `0f2edde`. Commit `9dc9c56` came out of them: one line in how a step starts its command (D7.5).

### Known limits (Phase 7)

- **Sleep and power cut are imitated** (SIGSTOP and `docker pause`; SIGKILL of everything in the same second). No real standby was tried.
- **One Postgres for the warehouse and for Airflow's own notes.** When it is down, nothing runs and the page is silent.
- **The lock against `make verify` does not cover the smoke and chaos scripts.** They call verify's module themselves; stop Airflow before them (D7.4).
- **Stopping a dead run's container was shown with a stand-in only.** In the live kill gold had finished before the next try came (D7.5).
- **A human who runs a newer gold run between two steps makes the DAG's run fail.** That is right, because the newer release stays, but the page shows a red run (D7.3, P12).

## Phase 8: monitoring, SLOs and alerts

**Read this first:**
- **An alert here is a line in a file.** Nobody is called: a mail or a chat would need somebody's address and a secret in the project.
- **It watches from the same laptop.** When the laptop sleeps or is off, the monitoring is too: the graphs have a hole, and no alert fires.
- **Two of five promises were missed in the two-hour run:** the job's memory and the recovery after a kill (below). Nothing was lost or doubled.
- **11 of 13 alerts are proven on a planned fault, one run each,** two of them in Phase 5 (below). The other two fired by themselves, and they were right: `JobMemoryHigh` in the two hours, and `DiskLow` for 15 seconds in Phase 5's live run.

### What it does

- **An exporter** reads Kafka, the job's status files, the Delta logs, gold's runs and the warehouse every 15 s and gives numbers to Prometheus. It writes nothing (D8.1).
- **A number that is not known is left out, never written as 0.** When Kafka is silent there is no lag, and not "lag 0".
- **A small sampler on the laptop** sees what no container can: memory of the containers, Airflow's services, leases, the disk.
- **13 alert rules.** Each has three tests with planted numbers: it fires, but not too early; it stays quiet; it clears (D8.2).
- **A service that somebody stopped is no fault.** `make spark-up` and `make spark-stop` leave a note of what should run; the same for Postgres and Airflow.
- **Four dashboards:** Overview, Pipeline, Resources, Warehouse. They are files in the repo, made by a program, and Prometheus' own tool checks each of their questions (D8.3).
- **On GitHub the Spark image gets three tries, a test gets one** (D10.4).

![Overview: the two hours with three kills. The three peaks are the kills; the red bars are the memory alert](docs/evidence/phase8/overview.png)

### How to run it

| Command | What it does |
|---|---|
| `make monitor-up`, `make monitor-status`, `make monitor-stop` | the exporter, the sampler, Prometheus (http://127.0.0.1:9090) and Alertmanager |
| `make grafana-up`, `make grafana-stop` | the dashboards on http://127.0.0.1:3000, only when you want to look |
| `make test-alerts` | every rule against planted numbers (needs Docker, half a minute) |
| `make smoke-alerts POINT=JobDown` | one real fault: it must fire its alert, clear after the repair, and fire no other. **It breaks the running pipeline for some minutes** |
| `make soak` | two hours of events at normal pace with three kills, then the SLOs |

### The promises (SLOs), and what was measured

Two hours at normal pace, 1,568 events, the job killed three times with SIGKILL (`make soak`, D8.5):

| Promise | Target | Measured | |
|---|---|---|---|
| Fresh | no message waits over 120 s in 99 % of the time | 100 %; the longest wait was 90 s | met |
| Recovers | nothing waits 180 s after a kill, in 95 % of the kills | 188, 242 and 98 s | **missed** |
| Clean | no valid message is refused | 0 refused | met |
| Within memory | the job stays under 2.8 of its 3 GiB | 2.891 at the highest, over the line 11 % of the time | **missed** |
| Released | a gold run is released within 30 min | no gold run ended in these two hours. The one of the quiet run took 33 s | not judged |

- **Memory is a real miss,** the highest that the job has ever reached here. It comes first in the next phase.
- **"Recovers" also asks a poor question.** Events come all the time, so "nothing waits" is rare even without a kill: 7 % of the calm moments would miss it too. The backlog of each kill was gone after 90 to 95 s. That reading was chosen
  after the run, so it does not count.

The targets were written down on 2026-12-22, before anything was measured. No target was changed afterwards.

### Alerts on real faults

`make smoke-alerts` breaks one thing in the running pipeline. The seconds include the time that the rule waits on purpose.

| Alert | What was broken | Fired after | Cleared after the repair |
|---|---|---|---|
| `PostgresDown`, `JobDown` | killed with SIGKILL | 84 s, 93 s | 16 s, 20 s |
| `KafkaDown` | stopped | 76 s | 14 s |
| `DataNotFresh` | the job slowed down to 3 % of one processor | 209 s, 180 of them on purpose | 56 s |
| `DeadLetters` | bad data sent | 3 s | 10 min: that is how far it looks back |
| `StaleLease` | a replay killed while it held the lake's lease | 631 s, 600 of them on purpose | at once |
| `TopicRecreated` | a scratch topic deleted and made again | 18 s | 24 s |
| `AirflowDown` | everything of Airflow killed | 145 s, 120 of them on purpose | 22 s |
| `MonitoringBlind` | the exporter stopped | 89 s | 24 s |

In these nine runs no other alert fired. In a quiet run of 20 minutes, with everything at work at once, none fired at all.

**Two faults did not work, and that is our mistake, not the alerts':** the planned fault for `ManyLateEvents` makes too few late events for its rule, and the script for `NotReleased` had an error, so its fault never happened. The script is
corrected, but neither run was repeated to get a green table (D8.4). *Phase 5:* with a stronger fault `ManyLateEvents` fired after 4 s and cleared 10 minutes later. `NotReleased` fired after 1,807 s, as its rule of 30 minutes wants, and cleared with the next compare.

### The final gate (Phase 8)

At `f42a811`, 24 December 2026 (`docs/evidence/phase8/gate/`):

| Check | Result |
|---|---|
| Lint; unit tests in UTC and in Kolkata time | ok; 1793 passed in both |
| Every alert rule and every question of the dashboards, by Prometheus' own tool | exit 0: 13 alerts and 3 helper rules, 52 questions |
| DAG tests; real DAG runs, one of them against the real `make verify` | 14 passed; 9 passed |
| Warehouse tests, with the exporter's login that is refused on every planted write | 167 passed |
| The Spark suite and the 18 kills of Phase 7 | not run again: nothing under `streaming/`, `common/`, `warehouse/` or `airflow/` and nothing in the Spark image has changed since |
| A fresh clone at `961498e`, with the commands of this README only | exit 0 at every step; 1793 tests passed; monitoring and dashboards up and down again. The Python packages came from this laptop's cache |

### Known limits (Phase 8)

- **15 seconds of sight.** A fault that is shorter than one look can be missed.
- **"Oldest waiting message" is up to 15 s too low,** and starts again when the exporter does.
- **One laptop, one small lake.** Two hours are no month: the SLOs say how this run went.
- **Start the monitoring from one folder only.** A second copy of the project uses the same containers and the same history. After the fresh clone `DeadLetters` fired for 1,216 old messages (D8.6).
- **`make monitor-status` can show an alert that is over** for up to 5 minutes after a restart of the monitoring.

## Phase 9: the dashboard

**Read this first:**
- **The game is invented, and a coin decides who wins.** So the win rates say nothing about a champion. They show that the intervals are right: about 95 of 100 should hold 50 %.
- **A flag on the page "Players to look at" is a hint, not a verdict.** A very good player looks the same.
- **Nothing is online.** There is a start file for a public page, tested on this laptop only.

![Champions: win rates with their 95 % intervals, from the live warehouse on 26 December 2026](docs/evidence/phase9/live-champions.png)

### What it does

- **Three pages about the newest released warehouse:** win rates by champion and patch, single matches with their ten players, and players with a flag.
- **The strip on top** says which release the numbers are from, how old it is, and whether every column equals Spark's gold.
- **It never mixes two releases.** dbt replaces the tables while somebody reads. The dashboard asks which build is released, reads, and asks again. If the two answers differ, it shows the last good numbers and says why (D9.2).
- **It cannot hold up a build:** a login of its own that may only read, short connections, and time limits (D9.1).
- **A number that is not known is shown as "not known",** never as 0.
- **A second source without Postgres:** one release as Parquet files in `dashboard/snapshot/`. It takes only the simulator's matches and refuses everything else (D9.4). The one in git holds 3,667 simulated matches: 99,888 messages that went through the whole pipeline on 26 December 2026, with 152 cheaters among 3,667 players; the rule found 114 of them and flagged nobody else (pictures in `docs/evidence/phase10b`).

### How to run it

| Command | What it does |
|---|---|
| `make venv-dashboard` | once: Streamlit and its packages in an environment of their own, about 0.4 GB |
| `make dashboard` | http://127.0.0.1:8501, on this laptop only. Ctrl+C ends it. Postgres must run (`make warehouse-up`) and hold a release (`make warehouse`) |
| `make dashboard DASHBOARD_SOURCE=snapshot` | the same pages without Postgres |
| `make dashboard-snapshot` | writes the snapshot from the newest release |
| `make test-dashboard` | the dashboard's tests, in databases of their own (about 2 minutes; needs `make venv-dbt` too) |

For a public page a hosting service would run `streamlit run dashboard/public/app.py`. That file shows the snapshot only and needs no database driver (D9.6).

### What is tested, and how

- **Every number on every page against SQL,** for Postgres, for the snapshot, and for a warehouse with odd rows.
- **A whole pipeline between two reads,** a build that starts between them, no release at all, a missing table, Postgres off, a wrong password (never printed). While two builds ran, each release had exactly one set of numbers.
- **The two ways of reading that look right and are wrong** are tests too, so nobody has to believe D9.2.
- **The public page** is started in a bare copy of the repo with Streamlit's own command, and opened over Streamlit's own connection.
- **17 faults planted in the dashboard's code:** 17 caught.

### The final gate (Phase 9)

At `17ad1c0`, on 26 December 2026. The outputs are in `docs/evidence/phase9/`.

| Check | Result |
|---|---|
| `make lint`, `make test-unit` in UTC and in Kolkata time | all pass, 2,004 unit tests each time |
| `make test-dashboard` | 143 passed, on Postgres containers of its own |
| `make test-warehouse` | 167 passed |
| A fresh clone, only commands that this README names | all pass; the three pages opened over Streamlit's own connection |

### Known limits (Phase 9)

- **A release's tables are read whole and kept in memory.** One million events take 2.4 s once, then 0.02 s per click, and 315 MB. About 5 million should be the end, because a statement may take 10 s (not measured).
- **The page does not refresh by itself.** A click or a reload asks for the newest release.
- **The live warehouse cannot be made into a snapshot:** 9 of its rows have the player "0", from tests that send odd data on purpose. The rule stays strict.
- **The live warehouse holds much test data:** most matches there have two players, and one starts in the future.

## Phase 10b: how fast is it?

Measured on the laptop with generated Avro messages; nothing else computed beside. Tables, conditions and what limits each number: [D10.6](docs/DECISIONS.md); the outputs: [docs/evidence/phase10b/](docs/evidence/phase10b/).

| Question | Answer |
|---|---|
| How fast does the job catch up? | about 2,400 messages a second through silver (1 million waiting) |
| How long does an event need at 100 a second? | 33 s in the middle, 50 s at worst |
| And at 1,000 a second? | 65 s in the middle, 105 s at worst, and the job keeps up |
| Gold, load and dbt over 1 million messages? | 89 s, 39 s and 85 s, with 0 differences |
| And over 5 million? | 221 s, 454 s and 406 s, with 0 differences; Postgres had 1 GB for it |
| And 5 million waiting messages, with a SIGKILL in the middle? | through in 41 minutes, every one of the 4,930,654 events once |
| What is full first? | the processor |
| Where does a silver batch of 40 rows spend its 16 to 19 seconds? | about 8 questions to Spark, most of them 0.5 to 4 s each; the rows cost nothing |
| What did two changes to silver save ([D10.7](docs/DECISIONS.md))? | 10 and 19 % of a small batch in two runs, 8 and 13 % when it has bad rows; at 100 events a second nothing that can be seen |

### Known limits (Phase 10b)
- **Postgres' usual 512 MB were enough for 1 million messages. For 5 million, give it 1 GB:** at the first try, with 512 MB, its own health check restarted it while dbt built ([WHAT_BROKE](docs/WHAT_BROKE.md)). The same command without the setting puts it back, and the data stays:

  ```
  WAREHOUSE_MEM_LIMIT=1g make warehouse-up
  ```

- **verify loads every message of a run into memory.** Its usual heap of 1 GB holds 100,000 messages, not 1 million. For 1 million it needs 2.5 GB in a container of 5 GB, and about 16 minutes:

  ```
  make verify MANIFEST=manifests/run_X.json SPARK_TOOLS_DRIVER_MEMORY=2560m SPARK_TOOLS_MEM_LIMIT=5g
  ```

- **A job from before this phase can hold a silver batch in its checkpoint that is too large for it.** Then it fails at every start. Starting it with the new code helps; with old code, start it once with a larger heap (D10.8):

  ```
  make spark-up SPARK_DRIVER_MEMORY=2560m SPARK_MEM_LIMIT=5g
  ```

- **How many events are late depends on the batch size** while the job catches up: 1 to 7 % of the same 1 million. None is lost; they are in the late table, and gold reads it.
- **An event needs more than 30 seconds,** because it waits for two batches in a row, bronze's and silver's.

## Real-data check (research, not part of the pipeline)

Before the Phase 3 quality gates, the simulator's events were compared with 50 real ranked
matches from a public game API (match summary + timeline per match): missing fields, nulls,
odd values, timestamp encoding, event types with no simulator equivalent, and the reverse.
The game, champions and simulator of VALKYRIE stay fictional. Code, method and the findings
(counts and field paths only, no ids or names) are in
[research/real_match_data/](research/real_match_data/), see its
[FINDINGS.md](research/real_match_data/FINDINGS.md). Raw data is never committed. The sample
is small and not representative: recent games of top-ladder players on one server.

Later 60 real matches went through the whole pipeline as a backfill, on a topic, a lake and a database of
their own: 50 with a SIGKILL in the middle, the same 50 again, and 10 older ones that came too late. Every
count was as expected, nothing was lost or counted twice, no player got a flag, and no real id
or name was found in anything that the pipeline wrote ([how and what](research/real_matches/README.md)).

VALKYRIE isn't endorsed by Riot Games and doesn't reflect the views or opinions of Riot Games or anyone officially involved in producing or managing Riot Games properties. Riot Games, and all associated properties are trademarks or registered trademarks of Riot Games, Inc.

## How this was built

VALKYRIE was built with AI assistance. This is exactly how:

- **Code:** written mostly by Claude Code, an AI coding agent,
  from written plans I approved. Most commits carry a
  `Co-Authored-By: Claude` line.
- **Planning and review:** done with Claude as a mentor. It
  proposed designs, tests and pass/fail rules, and reviewed
  every report with me.
- **My part:** I directed the project and made every decision,
  choosing among the options the agent and the mentor laid out.
  I approved each plan before any code was written and each
  pass/fail rule before any measurement ran, and I ran
  independent checks myself, such as predicting row counts and
  then reading them from the Delta logs.

Every decision and every failure is recorded with its reason
in docs/DECISIONS.md and docs/WHAT_BROKE.md.

## Repository layout

| Path | Contents |
|---|---|
| `simulator/` | Event generator, send planning (pacing, lateness), Kafka producer, manifest writer |
| `streaming/` | Spark jobs (bronze, silver, replay, gold, maintenance), quality gates, watermark and oracle rules, leases, start-up guards, verify, test-only fault hooks |
| `common/` | Manifest reader, Delta log reader, logging, the event schemas and the registry's client, shared by the laptop and the containers |
| `warehouse/` | The loader (lake to Postgres), the dbt project, and the steps load, build, compare, release |
| `airflow/` | The DAG `gold_warehouse`, how it runs a command, and the start and stop of Airflow as user services |
| `monitoring/` | The exporter, the sampler on the laptop, the alert rules with their tests, the four dashboards and the program that makes them |
| `dashboard/` | The dashboard: three pages, the rule for reading beside a build, the snapshot, and the start file for a public page |
| `e2e/` | Orchestrators for `demo`, `smoke`, `smoke-dupes`, `smoke-restart`, `smoke-late`, `smoke-faults`, `smoke-bad`, `smoke-replay`, `smoke-gold`, `smoke-mixed`, `smoke-validcopy`, `smoke-stop`, `smoke-recreate`, `smoke-alerts`, `smoke-avro`, `soak` and the chaos rounds; the replay, gold and maintenance wrappers; the timing check |
| `bench/` | Timing probes used for D2.4; the memory and batch-time measurer for the smoke runs (Phase 3; with `NMT=1` also the JVM's native memory, `e2e/nmt.py`, D4.6) |
| `tests/` | Unit tests, the chaos harness's own tests (`tests/chaos/`), Spark tests, warehouse tests, manifest fixtures |
| `research/` | Outside the pipeline: real match data vs the simulator (counts only), and real matches through the pipeline as a backfill (`real_matches/`) |
| `docker/`, `docker-compose.yml` | Images and services (Compose profiles keep memory use low) |
| `docker-compose.faults.yml` | Test only: turns the fault hooks on; used only by `make smoke-faults` |
| `requirements/` | Pinned Python dependencies: laptop (`dev.txt`), simulator image, Spark image, dbt's own environment (`dbt.txt`), Airflow's (`airflow.txt`), the dashboard's (`dashboard.txt`) |
| `docs/` | `DECISIONS.md`, `WHAT_BROKE.md`, `evidence/` |
