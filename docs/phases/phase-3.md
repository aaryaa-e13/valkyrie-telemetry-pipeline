[README](../../README.md) · [All phases](README.md)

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
clean `git status`. Outputs: [docs/evidence/phase3/gate/](../evidence/phase3/gate/)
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
