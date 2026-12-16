# Phase 3 evidence

The run outputs of the final Phase 3 gate (slice 6b, plan section 11), so a reader can check
the gate's numbers without the working logs (which are not in the repo).

**How these files were made (2026-12-16).** Each file is a copy of what a run printed: a
`SUMMARY {json}` line, a `GOLD {json}` line, the JSON document `make verify` prints, a
`CGROUPS {json}` line of `bench.cgroup_sampler`, a `bench.smoke_measure` record, a pytest
output, or step and result lines. JSON is written again with indentation; its content is
unchanged. One change was applied: in `gate/live/smoke-replay.summary.json` the machine's
host name in the refused lease line is written as `<host>` (1 string). Paths starting with
`/data/` or `/app/` are the containers' mount points, kept as printed. Before committing,
every file was scanned for absolute paths on the laptop, user and host names, e-mail
addresses, keys and secrets, and raw event payloads; every hit was read: 1 hit, the host name
above. The `event_id` values in the files are the simulator's generated ids, not event
contents.

## gate/ (the final Phase 3 gate at `393f6b6`)

Run on 2026-12-16 after `make spark-stop && make down && make up`, with a clean
`git status` at `393f6b6`.

| File | What it is |
|---|---|
| `steps.txt` | every step's result: the commit, step 1, `make lint` and `make test-unit` with their result lines, the collect-only totals, the fresh-clone check, the per-file Spark suite lines and the live batch lines |
| `collect-spark.txt`, `collect-unit.txt` | the collect-only count per test file (248 Spark tests in 22 files, 1006 unit tests in 58 files) |
| `spark/test_*.out` | the pytest output of each Spark test file, one JVM per file (`make test-spark SPARK_TESTS=<file> SPARK_TEST_ARGS=-rA`) |
| `spark/test_*.cgroups.json` | the cgroup sampler's line for that file's run: per container the anon and peak memory, OOM kills and swap |
| `live/<run>.summary.json` | the `SUMMARY` line of each live run: `smoke`, `smoke-bad`, `smoke-replay`, `smoke-late`, `smoke-faults-after_dlq` (one kill point, `--point after_dlq`) |
| `live/<run>.measure.json` | the `bench.smoke_measure` record of the same run: exit code, seconds, silver and bronze batch times, the job's memory line, and the cgroup sampler's per-container peaks |
| `live/gold.json` | the `GOLD` line of `make gold` after the runs |
| `live/verify-final.json` | `make verify MANIFEST=<smoke-late's manifest> LAYER=all VERIFY_ARGS="--gold --all-replays"`: the rules on the final lake, R12 over all 9 replays and R13 |
| `live/faults-config-check.txt` | the output of `make faults-config-check` (`0`) |

**Notes on reading these files.**
- In `verify-final.json`, R4 and R5 are "not checkable" (isolation, margin -651,476 ms):
  the smoke-faults runs sent after smoke-late put rows inside smoke-late's time window.
  D2.5 records this case: re-verifying a run after newer runs can say "not checkable", and
  the verdict that counts is the run's own verify. smoke-late's own verify, in
  `smoke-late.summary.json` (`verify.silver.oracle`), judged R4-R6d PASS while isolated
  (margin 1,018,246 ms).
- `smoke-faults-after_dlq.measure.json` gives 1407.1 s from a monotonic clock, while its
  `window` spans about 36 min of wall clock. The difference (about 754 s) equals the WSL VM's
  uptime lag behind the wall clock since boot, measured after the run (753 s). The VM was
  most likely paused or the host slept during the run (cause UNVERIFIED). The run's checks
  passed.
- `smoke-replay` leaves the job stopped by design (its lease probe starts the job while the
  replay holds the writer lease; the job refuses with exit 2). So its memory line has no
  heap or GC values; its SUMMARY keeps the job's JVM values read before the stop
  (`job_jvm_before_stop`).
