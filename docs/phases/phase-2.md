[README](../../README.md) · [All phases](README.md)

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
