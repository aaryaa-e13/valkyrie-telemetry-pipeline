[README](../../README.md) · [All phases](README.md)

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
[docs/evidence/phase4/](../evidence/phase4/) (D4.10).

- `make lint` and `make test-unit` (1489 passed) exit 0, also in a fresh clone.
- `make test-spark`: 298 tests in 27 files, all passed, with 0 OOM kills and 0 swap, in 12,465 s. A
  test container's anon memory reached at most 3.622 GiB of its 4 GiB limit. The suite ran on the
  code of `3a5023d`; only docs and unit tests changed after it.
- One live batch: `smoke`, `smoke-dupes`, `smoke-mixed`, `smoke-restart`, `smoke-late`,
  `smoke-validcopy`, `smoke-stop`, `smoke-faults` (2 points), `chaos-gate`, `smoke-bad`,
  `smoke-replay`, then `make gold`: 1,233 messages, 8 SIGKILLs of the job, 2 restarts of Kafka.
- **It took three starts,** because Claude Code's own gate script was wrong twice; no check of the
  pipeline failed (D4.10, [WHAT_BROKE](../WHAT_BROKE.md)).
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
