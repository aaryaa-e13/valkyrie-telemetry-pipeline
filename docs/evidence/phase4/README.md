# Phase 4 evidence

The run outputs behind the Phase 4 numbers, so a reader can check them without the working logs (which are
not in the repo).

**How these files were made (2026-12-23).** Each file is a copy of what a run printed or saved: a
`SUMMARY {json}` line, a `bench.smoke_measure` record, an evidence file of the chaos harness, the JSON
document `make verify` prints, a pytest output, or step lines. JSON is written again with indentation.
Only two things were changed:
- **Names:** the repo's path on the laptop is written as `<repo>` (4 places), the home folder as `<home>`
  (4) and the machine's host name as `<host>` (2).
- **Length:** a job's whole log and a memory sampler's time series are replaced by `<left out: N entries>`.
  The log of the refused start in `smoke-recreate.json` and slice 6's memory samples are kept in full.

Then every file was scanned for paths on the laptop, user and host names, e-mail addresses, keys, secrets,
IP addresses and raw event payloads. The hits that are left are `/tmp/pytest-...` paths inside a test
container. `SHA256SUMS` lists every file: `sha256sum -c SHA256SUMS`.

## gate/: the final gate, 2026-12-22 and 23

Run at `f404148`. The code is that of `3a5023d`; the one commit after it changes only docs.

| File | What it is |
|---|---|
| `steps.txt` | one line per step, with time, commit, exit code and messages sent |
| `lint.txt`, `test-unit.txt`, `faults-config-check.txt`, `clone-*.txt` | the same checks in the repo and in a fresh clone |
| `spark/` | all 27 Spark test files: `results.txt` has one line per file, `*.out` the pytest output, `*.cgroups.json` the container's memory |
| `live/<run>.summary.json`, `live/<run>.measure.json` | each live run's result line, and its time and memory |
| `live/gold.json`, `live/verify-final.json`, `live/log-check.json` | `make gold`, the full verify and `make log-check` after the runs |

**Notes on reading these files:**
- **The Spark suite ran in slice 8b,** on the exact tree of `3a5023d`, before that commit was made. It was not
  run a second time for the gate.
- **Two runs were spoiled by the gate's own script,** not by the pipeline (D4.10):
  - `smoke-stop-1-refused`: the job was still running, so `make smoke-stop` refused to begin. It sent nothing.
  - `smoke-faults-1-ended-early`: a guard in the script ended the run. Its first kill point had been judged by
    then: the lines `PASS after_resolutions` and `POINT {...}` are in the `.out` file. There is no `SUMMARY`
    line. The second point was run again: `smoke-faults-inside_bronze`.
- **R4/R5 in `verify-final.json` are "not checkable":** its run has bad data on purpose. Each run's own
  verify is the verdict that counts (D2.5). smoke-late's says PASS, isolated by 391.5 s.
- `smoke-replay` leaves the job stopped with exit 2 by design: its last step checks that the job refuses to
  start.

## after-gate/: a test bug, and why the gate still counts

After the gate only `docs/`, `README.md` and `tests/` changed (D4.10). Two unit tests had passed only on a
machine set to UTC. The fix is commit `d50be50`.

| File | What it is |
|---|---|
| `before-fix-Asia-Kolkata.txt` | `TZ=Asia/Kolkata make test-unit` at `f404148`: 2 failed, 1487 passed |
| `lint.txt`, `test-unit-<zone>.txt` | after the fix, in the repo: 1490 passed with `TZ` set to UTC, Asia/Kolkata and America/Los_Angeles |
| `clone-*.txt` | the same in a fresh clone of `d50be50` |
| `import_graph.py`, `import-graph.txt` | does a live run or a Spark test load a changed file? No. The script can be run again from the repo's root |

## The other folders

| Path | What it is |
|---|---|
| `chaos/round1`, `round2`, `round3-FAIL-last-read` | `make chaos`: ten stops of the job each (D4.7). **Round 3 is a FAIL and stays one:** its data checks passed, then the harness crashed on its last read |
| `chaos/round5-broker.json` | `make chaos-broker`: six stops of Kafka (D4.8). Stop 6 says `unread: 10`, but it came after the read (D4.8) |
| `chaos/round6-gate.json` | `make chaos-gate`: five kills of the job and two Kafka restarts, part of the final gate |
| `chaos/stops.md` | every stop of these rounds in one table, made from the files above; for Kafka's stops also what they really hit |
| `smoke-recreate.json` | the recreated topic: refused; and what Spark does without the check (D4.9) |
| `smoke-stop/` | stops during the job's start-up: live lake, fresh scratch lake, and the gate's run (D4.3) |
| `log-protect/` | Delta's log cleanup turned off on the live tables, 2026-12-18 (D4.1) |
| `nmt/`, `slices/S6.*` | where the memory outside the Java heap goes (D4.6) |
| `slices/` | result lines and measurements of the live runs of slices 1 to 8b. `S5b.2.summary.json` is a FAIL: a bug in the harness (WHAT_BROKE); `S5b.2-second-batch` is the run after the fix |
