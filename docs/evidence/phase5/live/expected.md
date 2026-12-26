# What I expect of slice 5.6 (live), written on 25 December 2026, before anything of it began

The OK came with the mentor's review (message of 25 December, part D). Nothing below had been run when this was written. The seeds are fixed, so the simulator could tell every number on paper (`paper56.py`: nothing sent, nothing read).
The numbers "before" are filled in from the checked backup, after the two live alert points.

## Before
| | Number |
|---|---|
| Kafka `game-events`, sum of all offsets | **25,897** |
| bronze | **25,897** |
| silver / late | **23,078** / **1,745** |
| dead letters (rows) / resolutions | **1,200** / **598** (602 open) |
| gold run, load, build | run **32**, load **12**, build **20**, released |
| backup | `data/backup/20261225T180915Z-pre-avro`: 27,298 files, 261 MB, every sha256 checked |

## The order
| Step | What | I expect |
|---|---|---|
| 1 | The backup is compared with the lake once more; `~/valkyrie` goes to the reviewed commit; new image | the same files, the same sums |
| 2 | `make registry-up`: the real registry topic `_schemas` is new and empty | number 1 = version 1, number 2 = version 2 |
| 3 | `QUALITY_RULES_VERSION=3` in the live `.env`; the job starts | two warnings "columns added": 4 for bronze, 2 for the dead letters, 1 for silver and late (`assists`). **No row changes.** The job knows numbers 1 and 2 |
| 4 | Run `v1`: 319 messages, version 1 | silver or late +319, dead letters +0 |
| 5 | Runs `mixed-1` (version 1, 311) and `mixed-2` (version 2, 317) at the same time; the registry gets SIGKILL in between | silver or late +628; `assists` filled in 66 of 89 kills of version 2, in none of version 1. The job does not stop for the registry |
| 6 | Run `damaged`: 210 messages of version 2, 44 of them damaged | 166 accepted. Dead letters +44: `bad_avro` 20 (10 cut off, 10 with the other version's number), `unknown_schema_id` 24 (12 with an unknown number, 12 with rubbish after the zero byte) |
| 7 | Version 3 (`gold` as text) | the registry says no (409); Kafka gets nothing |
| 8 | Chaos round 7: version 1 (260 messages, 244 events), then version 2 (270, 257), then a small run (14); 10 SIGKILLs | every id once; at least one kill after the switch; the switch falls before stop 4, 5 or 6 |
| 9 | One replay of `unknown_schema_id` with rules 3 | **heals nothing:** all 24 numbers were never registered. 24 stay open, none is counted twice |
| 10 | `make gold`, `make warehouse` | gold run and load one higher each; compare says equal; the loader names `silver.assists` and `late.assists` and goes on |
| 11 | `make verify LAYER=all` for all seven runs, `--gold --all-replays` | PASS, R16 PASS for every one. An old JSON run of Phase 8 still passes, with R16 "not checkable" |

## Sums
| | Grows by |
|---|---|
| Kafka and bronze | 319 + 311 + 317 + 210 + 260 + 270 + 14 = **1,701** (with the smoke tests at most 3,500) |
| Events that must be found once in silver or late | 319 + 311 + 317 + 166 + 244 + 257 + 14 = **1,628** |
| Duplicates that are dropped | 16 + 13 = **29** |
| Dead letters | **44** (1,628 + 29 + 44 = 1,701) |

How many of the 1,628 are late is not fixed on paper: it depends on when the batches run. It is at most the chaos rounds' planned late events; each run's verify checks its own (R4, R5).

## Alerts and memory
- `DeadLetters` fires in step 6 and clears 10 to 12 minutes later. `JobDown` may fire in the chaos round, because the job is down between two starts. **No other alert.**
- The job stays under 2.5 GiB (line 2.8), the registry under 0.2 (line 0.4).

## What makes me stop
An out-of-memory kill; the job over 2.8 GiB; the registry over 0.4; a verify that is not PASS; one id missing or double; a row from before that is different or gone; an alert that is not named here.
**The way back:** stop the job, `~/valkyrie` back to `main`, the lake from the backup. But the Avro messages stay in Kafka, and the old code cannot read them: it would make a dead letter of every one. So up to step 3 the way back is complete, and from step 4 on it needs your decision.

## Found while preparing (25 December, 16:25): the rules version and the smoke tests
`smoke-bad`, `smoke-replay`, `smoke-gold` and `smoke-faults` plant a match from a new region and expect that the job refuses it. That is rules version 1. With version 3 the job accepts the region, and these four turn red without any fault.
**So in 5.6 they run with `QUALITY_RULES_VERSION=1` in front of `make`.** A rehearsal on a scratch topic and lake checks all of them before anything goes live: `p5/rehearsal.sh`.
My expectation, written before it: all smoke tests pass with rules 1; `smoke-bad` with rules 3 fails, and only at the new region; chaos round 7 passes with rules 3.

## Added on 25 December, 18:15 UTC, before the start (the mentor's part D)
- **Kafka is stopped once, for 15 s, in step 5,** after the registry was killed, while both runs are being sent. No event may be missing. The job may end with exit 1 (allowed since D4.8); then it is started again.
- **After step 11, every smoke test once,** the same list as in Phase 4's final gate, chaos round 7 in place of round 6. Rules 3: smoke, dupes, mixed, restart, late, validcopy, stop, recreate. Rules 1: faults (two points), bad, replay, gold. I expect 12 to 270 messages each, about 1,240 together. **In all about 2,940 of 3,500.**
- **At the very end:** every data file of the backup is still in the live lake, byte for byte.
- **Alerts, corrected:** the smoke tests bring bad data and late events on purpose, so `DeadLetters` and `ManyLateEvents` may fire, and `JobDown` where a test stops the job. `KafkaDown` must not: 15 s and the start are under its 60 s. **`JobMemoryHigh`, `TopicRecreated`, `DiskLow` and `PostgresDown` never.**

## Corrections after the start (each found while it ran)
- 21:15 UTC, step 3: there are **four** warnings "columns added", one per table, not two. The columns are the ones named above. My miscount, nothing of the job.
- 21:36 UTC, step 8: version 2 began **before start 7, after six kills**, not before stop 4, 5 or 6. The moment depends on when the first run ends on the clock. The rule that counts held: four kills came after the switch. Of the kills two hit the start-up phase; the round wishes for
  four and only reports it.
- Step 8 ends with a gold run of its own (33). So step 10 makes run **34**, not 33.
- 22:01 UTC, step 10: the line above is wrong too. Gold stayed at run **33** and said "up to date": the chaos round had built it from exactly these tables, and the replay changed nothing. Load 13 and build 21, released, compare equal, as expected.
- 23:22 UTC, `smoke-late`: **no PASS, "not checkable" (exit 2). This point stopped; it was not repeated.** The data is right: 253 of 253 events, none twice, verify PASS, all sums equal Kafka's. The test may only judge the sorting of late events when no event waited 60 s or more until its batch
  began, and one waited 61.7 s. The reason is no accident: a silver batch now takes 19.4 s (middle value), so the test had 17 batches. It had 26 on 20 December (longest wait 52.2 s) and 20 in Phase 4's final gate (49.7 s). UNVERIFIED which part is the larger lake and which the new code.
  The eight other tests do not depend on it and went on.
- 01:36 UTC, seen only after the last test: **two alerts that I had not named.** My script does not look at the alerts between the tests, so I saw them late.
  - **`DiskLow`, 00:46:45, for one reading (15 s):** C: fell from 12.17 to 9.50 GB and was back at 12.16 at 00:47:00. By my own sheet this alert should have stopped the run. Nothing was damaged: the tests after it passed, and all sums are right. UNVERIFIED what took 2.7 GB; the size of
    Windows' page file did not change, and Docker's files do not shrink by themselves.
  - **`DataNotFresh`, 00:04:58 to 00:06:18:** `smoke-faults` had killed the job and kept it down while it looked at the tables. By design; I had forgotten to name it.
- 01:36 UTC: `smoke-recreate`, run once more with the repaired test: passed. (The file `recreate.txt` holds the second run. The first one's error is in `steps.txt`.)
