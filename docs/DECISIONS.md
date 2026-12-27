# Architecture Decisions

Short decision records: context, decision, tradeoffs. Newest phase last.

---

## Phase 1: Simulator -> Kafka -> Spark -> Parquet

### D1.1 Pin Spark 4.1.4, not the newest Spark
- **Decision:** Spark/PySpark 4.1.4, `spark-sql-kafka-0-10_2.13:4.1.4`, Java 17, Python 3.11, Scala 2.13.
- **Why:** Phase 2 needs Delta Lake. Delta's official compatibility table (checked 2026-11-14)
  lists Spark 4.0/4.1 only. Delta 4.4.x adds Spark 4.2, and no Delta release supports Spark 4.3 yet.
  4.1.x is the newest line that every source agrees on.
- **Tradeoff:** We miss 4.2/4.3 features, but we avoid a forced Spark downgrade in Phase 2.

### D1.2 Kafka in KRaft mode, single broker, `apache/kafka:4.3.2`
- **Decision:** One node acts as both broker and controller. It has no ZooKeeper and uses a fixed
  `CLUSTER_ID` with a named volume for data.
- **Why:** KRaft is the only mode in Kafka 4.x. One broker fits the 10 GB laptop budget.
  4.3.2 is a patch release on a mature, still-supported line. 4.4.0 is a brand-new .0 release.
- **Tradeoff:** Replication factor 1 means losing the broker's disk loses data. A broker
  *restart* is safe because data persists on the `kafka-data` volume. In production you would
  run 3+ brokers with RF=3 and `min.insync.replicas=2`.

### D1.3 Explicit topic creation; auto-create disabled
- **Decision:** `auto.create.topics.enable=false`. The one-shot `kafka-init` container creates
  `game-events` and then checks the partition count, failing loudly on a mismatch.
- **Why:** With auto-create, a typo in a topic name quietly creates a new topic with default
  settings. `--if-not-exists` also never fixes an existing topic, so we verify it.

### D1.4 Topic `game-events`: 6 partitions, 7-day retention
- **Why 6 partitions:** A partition is Kafka's unit of parallelism and ordering. Spark creates
  one read task per partition. With `local[4]`, 6 partitions keep the cores busy without the
  overhead of many tiny partitions.
- **Why 7 days:** This keeps enough history to replay into Spark (Phase 3) after a bug fix.
- **Tradeoff:** Increasing the partition count later changes which partition a key maps to, which
  breaks per-key ordering across the change. So we pick a sensible number up front.

### D1.5 Kafka message key = `match_id`
- **Why:** Kafka orders messages only within a partition, and the same key always goes to the
  same partition. So all events of one match stay in order and land together.
- **Alternatives:** `player_id` keeps per-player order (useful for anti-cheat) but splits a match
  across partitions. No key gives perfect balance but no ordering.
- **Risk:** Hot partitions are a risk only if a few keys dominate. Matches are many and similar in
  size, so the risk is low.

### D1.6 Event envelope with `event_id` and `match_seq`
- `event_id` is a **UUID v5 derived from `match_id:match_seq`** (fixed namespace). This changed
  from the planned random UUID v4 so that generation is deterministic: the same seed gives the same
  ids, and a logical event always has the same id however often it is resent or regenerated. It
  is the Phase 2 dedupe key. Consequence: re-running the simulator with the same seed sends
  *duplicates* on purpose, so use a new seed for genuinely new data.
- Determinism: one `random.Random(seed)` drives all choices in a fixed order. `event_time` starts
  at `start_time` (default: now, so Phase 2 watermarks don't treat the data as ancient). Pass
  `--start-time` for byte-identical runs. *(Updated in slice e: by default the timeline
  now ENDS at "now" instead of starting there, see D1.17. Content and ids are unchanged.)* A golden unit test guards against accidental changes.
- `match_seq` is a per-match sequence number starting at 1, with no gaps. It lets us (a) detect
  missing events (a gap), (b) detect duplicates (a repeated seq), and (c) restore the true order
  after shuffling, independent of clock timestamps. Two events in one match can share an
  `event_time`, but they never share a `match_seq`.
- Three timestamps: `event_time` (when it happened in the game, which can be late),
  `kafka_timestamp` (when it reached the broker), and `ingest_time` (when Spark processed it).
  Lateness = ingest_time - event_time. This drives Phase 2 watermarks.
- `patch_version` is stored on every event because the patch at play time is a fact about the
  event and cannot be looked up correctly later (patches change). It feeds the SCD2 table in Phase 6.

### D1.7 Simulator writes a ground-truth manifest per run
- **Decision:** Each run writes a manifest file. It contains per-match event counts plus the full
  list of unique `event_id`s and an order-independent checksum of them.
- **Why:** Phase 4's chaos tests must prove "unique events in == rows out". The manifest is
  ground truth that does not depend on Kafka or Spark being correct.
- **Tradeoff:** Listing every id costs disk (about 37 bytes per event, so roughly 1.8 GB at 50M
  events). The checksum is tiny but only says *whether* sets differ, not *which* ids. We will
  store both, and the id list can be switched off for very large benchmark runs.
- **Only broker-acknowledged events count as delivered.** The manifest is written after
  `flush()`, from the delivery callbacks. Failed ids are listed separately, so ground truth never
  includes an event Kafka didn't confirm. It is written atomically (temp file + rename).

### D1.7b Producer settings
- `acks=all` + `enable.idempotence=true`: the broker discards duplicates caused by the producer's
  *internal* retries. This does not cover the simulator being re-run or crashing mid-run, which is
  why downstream dedupe on `event_id` is still needed.
- `partitioner=murmur2_random`: librdkafka (the Python client) defaults to a CRC32-based
  partitioner, while Java clients use murmur2. Without this, the same `match_id` would land on
  different partitions depending on which client produced it. Verified: the Java console
  producer put both test keys on the same partitions (3 and 5) as the Python simulator.
- `linger.ms=20` + lz4 compression: small batching delay for better throughput.
  `delivery.timeout.ms=120000`: a message that can't be delivered in 2 min is reported as failed.
- Preflight `list_topics` check: fail fast with exit code 2 if Kafka or the topic is missing,
  instead of waiting for delivery timeouts.

### D1.7c Known limitation: burst mode sends events from the future (found in slice b)
- **Status: RESOLVED in slice e (2026-11-15), see D1.17.** The default pace is now `backfill`,
  which places the timeline so that it *ends* now; `realtime` sends each event at its
  `event_time`. Measured with `make timing-check` (Kafka `CreateTime` vs `event_time`): 0 events
  ahead in backfill, realtime and realtime-with-lateness runs; realtime events matched to 0 ms.
  The same check run on a manifest from before the fix reports the old bug. The text below is
  kept as the record of the problem.
- **Observation:** The generator builds the whole match timeline up front
  (`event_time = start_time + game offset`), and the simulator then sends every event
  immediately. So `event_time` is simulated game time running *ahead* of wall-clock time.
  Measured on the topic on 2026-11-14 (tiny config): 36/36 events had `event_time` later than
  their Kafka `CreateTime`, up to +124.5 s (a `match_end` sent two minutes before it
  "happened"). With the default config (20-40 min matches, staggered starts) the gap would be
  tens of minutes.
- **Why it matters for Phase 2:**
  - The watermark is `max(event_time seen) - allowed delay`. Future timestamps push it ahead of
    real time, so normal events can be wrongly treated as too late and dropped.
  - Lateness (`ingest_time - event_time`) becomes negative, which makes latency and freshness
    metrics meaningless.
  - Late and out-of-order data become impossible to test on purpose, because the "lateness" is
    an accident of how events are sent.
- **Acceptable for Phase 1:** The raw Parquet job just appends and doesn't use event time.
- **Decision:** Add a pacing mode before Phase 2 watermarks (plan in D1.13).

### D1.8 Small-files tradeoff of the 10-second trigger
- **Decision:** The Spark job uses `trigger(processingTime="10 seconds")` and
  `maxOffsetsPerTrigger=50000`.
- **The problem:** Every micro-batch writes at least one new Parquet file per output partition
  touched, per write task. At one batch every 10 s that means at least 8,640 batches per day. Each
  can write several files, many of them only a few KB. Lots of small files hurt because:
  - each file has fixed overhead (open, footer and metadata read, listing), so reads slow down;
  - Parquet compression and column statistics work best on large files (128 MB-1 GB is the
    usual target);
  - the file listing and Spark's `_spark_metadata` log grow without limit.
- **Why accept it in Phase 1:** A short trigger gives low latency (data is queryable within
  about 10 s) and makes the demo easy to observe. Event volume on a laptop is small.
- **Mitigations:** (1) Phase 2 moves to Delta, which supports `OPTIMIZE` compaction.
  (2) A scheduled compaction job runs in Airflow (Phase 7). (3) `coalesce` within a batch limits
  files per batch. (4) For benchmarks, a longer trigger (for example 1 min) trades latency for
  fewer, larger files.
- **Interview line:** "Trigger interval is a latency-vs-file-size dial. Streaming sinks always
  need a compaction story."

### D1.9 Raw Parquet partitioned by `ingest_date`
*Phase 2 slice 2: the raw layer is now the bronze Delta table (D2.2). The `ingest_date`
partitioning and the reasons below are unchanged.*
- **Why:** In the raw layer, late events always land in today's folder and old folders never
  change. That makes reprocessing ("redo yesterday's arrivals") and compaction simple.
  Partitioning by `event_date` moves to the silver layer.
- **Why not also by `event_type`:** That multiplies folders and makes the small-files problem
  (D1.8) worse.
- **Tradeoff:** A query by event date may scan two ingest folders, because late events can
  arrive the next day.

### D1.10 Spark in its own container, local mode, hard memory limits
- **Decision:** `local[4]`, `spark.driver.memory=2g`, container `mem_limit: 3g`,
  `spark.sql.shuffle.partitions=8`. A custom image (python:3.11-slim + OpenJDK 17 + pyspark 4.1.4)
  pins Python to exactly 3.11.
- **Why:** Without hard limits, Spark can exhaust WSL2 memory and freeze the machine. The 1 GB
  headroom covers JVM off-heap memory and Python worker processes.
- **Budget:** Kafka 1 GB + Spark 3 GB + simulator 256 MB is about 4.3 GB of the 10 GB available.

### D1.11 Compose profiles
- Kafka (and `kafka-init`) are *core* services with no profile. Spark (`spark`) and the simulator
  (`sim`) each get a profile, so only what is needed runs.

### D1.12 Raw job details (slice c)
*Phase 2 slice 2: the job is now `streaming/bronze.py` and writes Delta (D2.2). Parsing,
`ingest_time`/`ingest_date`, `failOnDataLoss`, `startingOffsets` and the SIGTERM handling below
are unchanged.*
- **Connector JARs are baked into the image at build time** (`docker/spark/fetch_kafka_jars.sh`,
  renamed `fetch_jars.sh` in Phase 2; jar set, exclusions and SHA-256 lock: D2.1).
  It resolves `spark-sql-kafka-0-10_2.13:4.1.4`, adds `kafka-clients-3.9.1`, `commons-pool2-2.12.1`
  and the token provider, and skips JARs Spark already ships (lz4, snappy, slf4j, hadoop), so a
  library is never on the classpath in two versions. The container needs no internet at runtime.
  The alternative, `--packages` at startup, downloads on every fresh container and fails offline.
- **Connector vs broker:** `kafka-clients` 3.9.1 with broker 4.3.2 is verified working. Kafka 4.x
  dropped support only for clients older than 2.1.
- **`failOnDataLoss=true`:** if retention deletes offsets we have not read yet, the job stops
  instead of silently skipping data. Losing data should be loud.
- **`startingOffsets=earliest`** applies only to the very first run. After that the checkpoint
  decides where to start. Changing the option later has no effect, a common surprise.
- **Parse failures never fail a batch.** `from_json` runs in PERMISSIVE mode, and timestamps use
  `try_to_timestamp`, because Spark 4 has ANSI mode on by default, where `to_timestamp` throws on
  bad input. `parse_ok=false` and `raw_value` is kept. A real dead-letter queue comes in Phase 3.
- **`ingest_time = current_timestamp()`** is one value per micro-batch, not per row. The session
  time zone is forced to UTC so `ingest_date` doesn't depend on the container's time zone.
- **Started with plain `python -m`, not `spark-submit`:** Python is then PID 1 (via `init: true`)
  and receives SIGTERM, so it can stop the query cleanly (exit 0, "query stopped").
  `spark.driver.memory` still applies, because PySpark passes builder configs to the JVM launcher.
- **Measured (2026-11-14, tiny data):** Spark 626 MiB of 3 GiB, Kafka 523 MiB of 1 GiB.
- **Small files observed:** the first batch wrote 5 Parquet files for 37 rows (one per Kafka
  partition with data). See D1.8.

### D1.14 Phase 1 produces duplicate rows. This is why Phase 2 exists.
- **Shown in slice (c):** seed 501 was sent twice (two producer sessions, identical `event_id`s).
  The raw job wrote both copies. `verify_manifest` against the first seed-501 manifest:
  13 expected ids, 13 found, **26 rows, 13 duplicate rows** (every id twice). That is PASS for
  "nothing lost" but **FAIL with `--fail-on-duplicates`**.
- **Why nothing upstream prevented it:**
  - Producer idempotence removes duplicates only from one producer session's internal retries.
    A re-run, a crashed and restarted simulator, or a client that retries at the application
    level creates a new session.
  - Spark's checkpoint plus the file sink prevent duplicate *files* from a re-run *batch*
    (exactly-once *processing* of Kafka offsets). They know nothing about two different Kafka
    messages that carry the same event.
- **Consequence:** the raw layer is "at-least-once per event". Counting rows would double-count.
- **Phase 2 fix:** Delta Lake + `MERGE` on `event_id` (idempotent upsert) and streaming dedupe
  with a watermark. The Phase 2 bar is `verify_manifest --fail-on-duplicates` = PASS after
  deliberately sending duplicates.
- **How to say it:** "Kafka plus Spark checkpoints give exactly-once *processing* of offsets.
  End-to-end *effectively-once* needs a stable event id and an idempotent sink."
- **Fixed in Phase 2 slice 3 (D2.3):** silver keeps one row per `event_id`. Seed 501: bronze
  still has 26 rows (by design), silver has 13, each the first send; verify `--layer all`
  PASS. `make smoke-dupes` repeats the test with a fresh seed on every run.
- *Updated in Phase 2 slice 7:* the "Phase 2 fix" above is not what was built. Phase 2 uses
  no Spark streaming dedupe (`dropDuplicates*` drop rows behind the watermark silently, see the
  D1.17 note). It dedupes inside each micro-batch and across batches with an insert-only
  `MERGE` (insert if absent, not an upsert, D2.3), and routes rows behind its own watermark to
  a late table instead of dropping them (D2.4).

### D1.15 End-to-end checks: how we know Spark has processed a run (slice d)
Built in steps: d1 = manifest offsets + status file (this entry); d2/d3 add the orchestrator.

**Finding: the progress event fires only after the batch is committed (Spark 4.1.4).**
- *Source* (tag `v4.1.4`, `MicroBatchExecution.executeOneBatch`): `runBatch`, then
  `sink.addBatch`. For the Parquet sink, `FileStreamSink.addBatch` then `FileFormatWriter.write`
  then `ManifestFileCommitProtocol.commitJob` then `fileLog.add(batchId)`, so
  **`_spark_metadata/N`** is written before `addBatch` returns. Next, `markMicroBatchEnd` writes
  `commitLog.add`, which is **`commits/N`**. Only then does `finishTrigger` call
  `updateProgress`, which posts the `QueryProgressEvent`. The listener bus delivers events
  asynchronously, which can only make it later still.
- *Experiment* (2026-11-14, `rate` source to Parquet, 1 s trigger, listener checks files when
  the event arrives): **29 batches, 0 violations.** Both files existed every time.
- *Gotcha found by the experiment:* every 10th batch (default `compactInterval=10`) the sink log
  entry is `_spark_metadata/9.compact`, not `9`. A tool that looks for plain `N` files would
  wrongly conclude "not committed". That is one more reason not to parse Spark's internal
  files, and to read Parquet only through Spark.
- *Decision:* the progress event is a safe "batch durable" signal, so we use it. Fallback if a
  future Spark version changes the order: poll the checkpoint's `commits/N`.

**Status file** (`data/status/raw_to_parquet.json`, written by the job's progress listener).
- Contents: `query_id`, `last_batch` (batch id, run id, row count, start and end offsets), and
  the last 100 batches. It is written atomically (temp file + rename), so readers never see a
  partial file. A write error only logs a warning and never stops the streaming query.
- Why our own file instead of parsing `offsets/N` and `commits/N`: the checkpoint layout is
  internal and undocumented (see the `.compact` gotcha). Our file is small, documented and
  unit-tested. Cost: one more moving part in the job.
- History survives restarts if `query_id` is unchanged (it is stored in the checkpoint). A new
  `query_id` means the checkpoint was reset, so history starts fresh rather than mixing in
  offsets from a different query.

**Manifest v2** adds `kafka_offsets {partition: {min, max, count}}` from the delivery callbacks
(acknowledged messages only).
- **Catch-up rule:** a run is processed when, for every partition it wrote to,
  `committed end_offset > max`. Spark end offsets are exclusive ("next offset to read"), hence
  `>` and not `>=`.
- Checked live: run offsets p2 5..10 and p4 7..13; status end offsets p2=11, p4=14, so caught up.
  Verify: 13/13, 0 duplicates.
- **Readers accept v1 and v2** (`common/manifest_reader.py`). v1 manifests (seeds 42 to 601) still
  verify; they just cannot be used for offset-based waiting.

**Duplicates stay a report, not a failure, unless `--fail-on-duplicates` is given.** Plain
`make verify` on seed 501 reports "13 duplicate rows reported, not failing" and passes. That is
the Phase 2 motivation (D1.14) and must stay visible. demo and smoke will pass
`--fail-on-duplicates`, because they use a fresh seed and expect zero duplicates.

### D1.16 Orchestrator, `spark-tools`, `make demo` / `make smoke` (slice d2)

**Flow** (`e2e/orchestrator.py`, laptop side, stdlib + `common/` only): seed in Python (epoch ms)
-> check Kafka, start Spark (idempotent `up -d`) -> **baseline** status snapshot -> simulator
run -> find the one manifest for that seed (v2 or later: it needs the Kafka offsets) ->
**contiguity check** -> **pre-run guard** -> wait for catch-up -> verify in `spark-tools` with
`--fail-on-duplicates`. The pure logic lives in `e2e/catchup.py` and is unit-tested (34 tests
in slice d2). Docker calls are thin wrappers in `e2e/docker_ops.py`, each with a timeout.

**Exit codes:** 0 pass, 1 verify failed, 2 setup problem, 3 Spark did not catch up (timeout *or*
container stopped; we don't wait out the timeout if the container is gone), 4 contiguity
violation. `make` itself always exits 2 on failure, so the real code is in the final
`SUMMARY {json}` line. Scripts and CI should read that line, or call the Python module directly.

**Finding: Spark 4.1.4 posts no progress events while idle.** Experiment (2026-11-15, our job,
10 s trigger, status file polled every 1-2 s):
- After a restart with no new data: 150 s, **0** status updates, **0** `batch progress` lines.
- After a batch with data (batch 9): 139 s idle, **0** further updates.
- So the status file is event-driven, not a heartbeat. `updated_at` can be hours old on a
  perfectly healthy idle job. (Older Spark versions sent "no-data" progress events every 10 s;
  4.x does not, at least with our listener. We ignore `onQueryIdle`; using it as a heartbeat is
  a possible later improvement.)
- **Consequence for the hints:** an old `updated_at` is never evidence on its own. "Status file
  not updating" is only diagnosed when the *logs* show a batch committed during the wait that
  the file does not show, or a `could not write status file` warning.

**Timeout diagnosis** (always prints container state, Kafka state, status file
MISSING/UNREADABLE/age, the lag table and the last 40 log lines, then one hint):

| Hint | Rule |
|---|---|
| stopped | container exited with code 0 (e.g. `make spark-stop`) |
| crashed | container missing, non-zero exit, or OOMKilled |
| status file not updating | logs show a batch_id newer than the file, or status write warnings |
| slow | batches committed during the wait, or remaining offsets went down |
| too early to tell | none of the above, and waited < 2 trigger intervals |
| stuck | none of the above, after >= 2 trigger intervals |

All six were exercised live, except "slow" and "stuck" (unit-tested only).

**Contiguity check.** For every partition: `count == max - min + 1`. If it isn't, another
producer wrote into the run's offset range, and we stop with exit 4 before waiting. Shown live
with a real second simulator writing at the same time: "partition 0: run wrote 20 messages but
its offsets span 493..563 (71 slots) -> 51 offsets in that range came from another producer".
Caveat: if we ever use Kafka transactions, commit markers take up offsets, so this rule would
need to change.

**Stale-status guard (freshness).** Offsets alone are not enough. If the topic is recreated,
offsets restart at 0, and an old status file with end offsets of, say, 900 would "prove" any new
run is caught up. Two checks:
1. *Pre-run guard (exit 2):* the baseline is taken **before** the run is sent. If the baseline
   already has a committed end offset greater than the run's first offset, the status cannot
   describe this topic's history ("topic probably recreated"). Shown live with a faked status
   file (end offsets 99999).
2. *Freshness:* "caught up" also requires (a) the manifest's topic name in the status offsets,
   and (b) a batch committed **after** the baseline (higher `batch_id`, same `query_id`), or a
   new `query_id` (checkpoint reset: the new query re-reads the topic, so its offsets are new
   evidence).
- **Limitation:** neither the status file nor the manifest records Kafka's topic **ID** (a UUID
  that changes when a topic is recreated), only its name. So the guard can't catch a recreated
  topic that has *already* grown past the old offsets before the run. Also, we haven't tested
  what Spark itself does when the topic is recreated under an existing checkpoint (we expect
  `failOnDataLoss=true` to stop it, but that is unverified). Recording the topic ID in both
  files would close this gap. Deferred to Phase 4 (chaos).
  *Update (Phase 4 slice 8b): closed by D4.9.* Both files now have the ID, and the job itself
  refuses a recreated topic.

**`spark-tools` service** (profile `tools`): same image, `pull_policy: never`, 1.5 GB limit, no
ports or `container_name` (runs next to the streaming job), no `depends_on` Kafka, and **`./data`
and `./manifests` mounted read-only**. Spark's scratch space is `SPARK_LOCAL_DIRS=/tmp/spark-local`
inside the container's own filesystem, not a host mount. Proven live: verify PASSes, `touch
/data/x` fails with "Read-only file system", and `mount` shows `/data ... (ro,...)`. Reading
the sink's `_spark_metadata` needs no writes. `make verify` now uses it too.
*Updated in Phase 2:* verify reads the Delta tables now (D2.2), still with `./data` read-only.

**demo vs smoke:** same code. smoke = tiny config, 90 s timeout, short output. demo = 20 matches
(~1250 events), 180 s timeout, verbose (lag table, full verify report, where to look). Both
build images quietly first (`make e2e-images`). Live numbers on this laptop: smoke ~31 s total
(catch-up 4-6 s, verify ~20 s, mostly JVM start-up), demo ~36 s.

**Restart check: `make smoke-restart` (slice d3, `e2e/smoke_restart.py` + pure `e2e/restart.py`).**
- *Scenario:* baseline -> graceful stop (assert exit 0) -> new-seed run sent while Spark is
  down -> restart -> catch-up -> checks. About 48 s if Spark is already running, ~64 s if it
  has to be started first. The job is down for ~20-30 s and **always left running**: a
  `finally` block restarts it, and if that fails, the last line says `Start it with: make spark-up`
  and the SUMMARY has `"spark_left_running": false`.
- *Baseline (E0):* Kafka's real end offsets (`kafka-get-offsets.sh --time -1`) vs the status
  file's committed end, not "status stopped changing". Because idle Spark is silent, that's the
  only way to know the baseline is complete. E0, B0 (batch id), Q0 (query_id) and R0 (run_id)
  are read from the status file *after* the stop, when nothing can change them.
- *First post-restart batch:* the history entry with batch_id **B0 + 1** under the same Q0.
  Batch ids go up by exactly 1, so if B0 + 1 isn't there we can't prove anything (e.g. evicted
  from the 100-entry history). Its run_id must differ from R0 and equal the run_id in the new
  process's `query started` log line. A batch that was planned but not committed before the stop
  is re-run as B0 + 1 and must also start at E0.
- *Checks:* no re-read (start == E0 in every partition; later batches chain end -> start), no
  skip (rows read after restart == run count; run.min == E0 and final end == E0 + count per
  written partition; untouched partitions don't move), and verify `--fail-on-duplicates`.
  "Cannot prove" (E0 missing for a written partition, `start_offset` null, wrong run_id) fails.
  It never passes.
- *Independent data check (not our listener):* Parquet rows counted from **file footers** with
  pyarrow (no JVM, ~0.03 s for 76 files) after the stop and after catch-up; the delta must equal
  the run count. Footers also count files Spark never committed (aborted batches), so we
  cross-check the "after" total against Spark's committed total, which verify already reports
  (`parquet_total_rows`), at no extra JVM cost. If they're equal, there are no uncommitted files
  after. The file sink only adds files, so there were none before either, and the footer delta
  is exactly the committed delta. Checked once by hand: footers 4677 == Spark 4677. Cost: pyarrow
  26.0.1 added to dev requirements (no transitive deps).
  *Superseded in Phase 2 slice 2 (D2.2): the footer count is replaced by a Delta-log count, the
  footer-vs-committed cross-check by log-vs-Spark time travel, and a txn identity check is new.*
- *Why the rewind test matters:* verify only looks at **this** run's ids. A restart that re-read
  the previous run's last message would still pass verify. Only start == E0, the row count and
  the Parquet delta catch it (shown with a faked evidence file).
- *Evidence file:* every run writes `data/e2e/smoke_restart_<run_id>.json` with all inputs to
  the checks. `--check-evidence FILE` re-runs the checks offline. The faked failure paths are
  edited copies, so there are no fault-injection hooks in the live code.
- *Exit codes:* d2's 0-4, plus **5 = restart rule failed** (stop exit code, re-read, skip,
  Parquet delta, cannot prove). Verify failing on its own gives 1.
- *Assumption:* nobody else writes to the topic. If someone does, run.min != E0 stops the test
  with exit 4 (shown live with a second simulator: "p5: run starts at 966 but E0 is 888").
- *Out of scope until Phase 4:* `kill -9`, killing a batch midway, Kafka restarts, topic
  recreation.
- *Update (Phase 2 slice 6, D2.6):* two statements above are now narrowly out of date: "no
  fault-injection hooks in the live code" (*Evidence file*) and "`kill -9`, killing a batch
  midway" (*Out of scope*). Test-only hooks exist at the silver write boundaries
  (`streaming/faults.py`, inert unless `docker-compose.faults.yml` sets them), and
  `make smoke-faults` SIGKILLs the job at each of them plus once inside bronze. Kafka restarts
  and topic recreation are still not tested.
- *Phase 2 run times* (bronze + silver, verify of both layers; `docs/evidence/phase2/`):
  `make smoke` 139.5 s and 225.1 s, `make smoke-restart` 189.6 s (Phase 1: ~31 s and ~48 s).
  In the final Phase 2 gate (after `make down && make up`): smoke 340.9 s, smoke-restart 400.6 s.

### D1.13 Plan: simulator pacing modes + deliberate lateness (BUILT in slice e, see D1.17)
> **Status: built on 2026-11-15.** This is the original plan, kept for the record. D1.17
> describes what was actually built. Differences from this plan: (1) the default pace is
> `backfill`, not `realtime`; (2) lateness comes from a per-event sha256 hash, not from a
> second `Random` stream (`Random(seed, "lateness")` is not valid Python anyway); (3) delays
> come from two bands with a gap between them, not "5-60 s plus a 10 min tail"; (4) the send
> order is a plain sort, not a priority queue (all events exist up front).

Rule: **the event content stays deterministic; only *when* it is sent changes.** The generator
stays a pure function that builds the timeline. A new *scheduler* layer decides send times.

- **`pace: realtime`** (new default for streaming demos):
  - Each event is sent when the wall clock reaches its `event_time`. The simulator sleeps until
    then, so `event_time ≈ send time` (within milliseconds).
  - A `time_scale` factor (e.g. 30 = 30x faster) shrinks the in-game time gaps *before*
    `event_time` is stamped, so `event_time` still matches the real send time. `duration_s`
    keeps the game value, because it is "game clock" data, not a timestamp.
  - Throughput comes from many matches overlapping (`match_interval_s`), not from bursts.
- **`pace: backfill`** (replaces today's burst behaviour, for bulk loads and benchmarks):
  - Sends as fast as possible, but the timeline is placed so its last event is at or before
    *now* (`start_time = now - total span`). Every event is then in the past, like replaying
    history. No more timestamps from the future.
- **Deliberate lateness (`late_fraction`, `late_delay_s`):**
  - A *separate* seeded RNG (`Random(seed, "lateness")`) picks which events are late and by how
    much. Turning lateness on or off doesn't change any event or event_id, only the send order.
  - A late event keeps its `event_time`, but its send time becomes `event_time + delay`. The
    scheduler is a priority queue ordered by send time, so late events really do arrive after
    newer ones (out of order within the partition). `match_seq` lets us detect and restore the
    true order.
  - The delay distribution is chosen to straddle the planned Phase 2 watermark (e.g. most events
    5-60 s late, plus a small tail of about 10 min). That way the tests cover "late but accepted"
    and "too late" cases.
- **Manifest additions:** pacing mode, `time_scale`, and for each late event its planned delay.
  Phase 2 tests can then assert exactly which events must appear (delay within the watermark)
  and which are expected to be dropped or routed elsewhere.
- **Guardrail:** In realtime mode, a check reports any event sent more than a small tolerance
  *before* its `event_time`. In Phase 3, Spark will also flag `event_time > ingest_time + 5 min`
  as a data-quality issue (clock skew or a bad client).
- **Out of scope here:** Injecting duplicates and shuffling order belongs to Phase 4. Those will
  reuse the same scheduler.

### D1.17 Pacing modes, deliberate lateness, manifest v3 (slice e, as built)
Rule: **what an event is never changes; only when it is sent.** The generator is untouched.
`tests/unit/test_event_id_pins.py` pins the event_ids of seeds 42 and 7, captured from the code
before this slice; no pacing or lateness setting may change them.

Code: `simulator/schedule.py` (pure planning), `simulator/sender.py` (the only place that
waits), `simulator/main.py::prepare_run`, `simulator/manifest.py`, `common/manifest_reader.py`,
`e2e/timing_check.py`.

**Pace modes (`pace`, `--pace`)**
- `backfill` (default): send as fast as possible. With no `start_time` the timeline is placed
  so that its last `event_time` is "now", so every event is in the past, like replaying
  history. With an explicit `start_time` the run is refused (exit 2) if its last event would be
  in the future.
- `realtime`: each event is sent when the wall clock reaches its send time. The timeline starts
  1 s after "now". `start_time` (except with `--dry-run`) and `rate_per_s` are refused.
- `time_scale` (default 1): divides all gaps in the timeline before `event_time` is stamped, so
  `event_time` still equals the real send time. `duration_s` is not scaled (it is game-clock
  data, not a timestamp). Delays of late events are NOT scaled either: a watermark is measured
  in real seconds.
- *Why backfill is the default:* it finishes at once, so `make smoke`, `make demo` and
  `make smoke-restart` keep their run times, and it already removes the future timestamps.
  *Tradeoff:* with the default config, event times are up to ~50 minutes old on arrival.
- *Realtime waiting:* due times are tracked on the monotonic clock (the wall clock can jump,
  e.g. when WSL2 resumes), the wait is `producer.poll(timeout)` so delivery callbacks keep being
  served, and just before each send the wall clock is checked so that no event leaves before
  its own `event_time`. If the laptop falls behind, events go out late but in the same order.

**Deliberate lateness (`late_fraction`, default 0 = off)**
A late event keeps its `event_time` but is sent `delay` later, so it arrives after newer events
of the same match (out of order within the partition). Exact formula:

```
digest = hashlib.sha256(f"{seed}:lateness:{event_id}".encode("utf-8")).digest()
u1 = int.from_bytes(digest[0:8],   "big") / 2**64
u2 = int.from_bytes(digest[8:16],  "big") / 2**64
u3 = int.from_bytes(digest[16:24], "big") / 2**64
late     = u1 < late_fraction
band     = "very" if u2 < late_too_late_share else "slight"
lo, hi   = (2.0, 3.0) if band == "very" else (0.1, 0.5)      # multiples of W
delay_ms = round((lo + u3 * (hi - lo)) * assumed_watermark_s * 1000)
```

- `hashlib` on purpose, never Python's `hash()`: `hash()` is salted per process
  (PYTHONHASHSEED), so the plan would change on every run. A test checks two processes with
  different hash seeds give the same result.
- It never touches the generator's RNG. An event's lateness depends only on
  (seed, event_id, settings), so adding matches or changing pace or `time_scale` never changes
  it, and raising `late_fraction` only adds late events.
- `late_too_late_share` (default **0.2**) is the share of the *late* events that land in the
  `very` band. It is a setting, not a side effect.
- `assumed_watermark_s` = W (default **30**, a placeholder). Phase 2 chooses the real
  watermark; the bands are multiples of W, so one number rescales every delay.
  **Changed in Phase 2 slice 4:** the default is now **60**, the silver job's
  `WATERMARK_DELAY_S` (D2.4). Bands at W = 60: slight 6-30 s, very 120-180 s, so `make
  sim-late` takes up to about 3.5 min. Old manifests keep their recorded 30. A unit test
  (`tests/unit/test_watermark_defaults_agree.py`) checks that the simulator, job and compose
  defaults agree; there is no shared code on purpose.

| Band | Delay | `expected` |
|---|---|---|
| on time | 0 | `keep` |
| `slight` | 0.1 W to 0.5 W (3-15 s at W = 30) | `keep` |
| `very` | 2 W to 3 W (60-90 s at W = 30) | `may_drop` |

**The band rule.** `expected` is decided by the band, i.e. by the planned delay, not by
`stream_lag_ms`.
- `stream_lag_ms` (recorded per late event) is how far the newest `event_time` sent before the
  event is ahead of the event's own `event_time`. That is the quantity a watermark compares,
  and it is never larger than the delay.
- `keep` for `slight` events **relies on the dead zone between 0.5 W and W**. Sending is
  asynchronous: a message handed to the client slightly later can reach the broker slightly
  earlier (another partition, batching, a retry). So a neighbouring newer event may overtake a
  late one and push the watermark a little further than planned. A slight event is at most
  0.5 W behind the stream; the other 0.5 W absorbs that reordering. No delay is ever generated
  between 0.5 W and 2 W, so no test outcome depends on millisecond timing.
- `may_drop` means *allowed*, not *obliged*, to be rejected. A very late event with a small
  lag (for example at the very end of a run, when nothing newer exists) will normally be kept.
  It is still labelled `may_drop`, because "nothing newer overtakes it" cannot be promised.

**What lateness can and cannot show**
- Spark's watermark is `max(event_time seen in EARLIER micro-batches) - W`. It never looks at
  the wall clock.
- **Backfill lateness cannot demonstrate drops.** In backfill the events are sent in late
  order but without waiting, so a whole run lands in one or two micro-batches and the watermark
  hardly moves while they are processed. Backfill lateness only tests out-of-order handling.
  **Phase 2 late-drop tests must use `pace: realtime`.**
  *Updated in Phase 2:* realtime alone was not enough: the tiny realtime timeline (~15 s) is
  shorter than W, so `make smoke-late` uses a longer config (`simulator/config.late.yaml`,
  D2.5). `make smoke-faults` also routes a whole backfill run to late, by sending it with a
  timeline 30 minutes in the past after newer data was processed (D2.6). That is routing
  across runs, not lateness inside one run, so the sentence above still holds.
- **UNVERIFIED claim, to re-check against Spark 4.1.4 at the start of Phase 2:** "Structured
  Streaming has no side output for too-late rows; stateful operators drop them silently." This
  comes from general knowledge of Spark, not from a test in this repo. If it is true, Phase 2
  must route too-late events to a table itself, because silent drops would break the oracle.
  *Checked at the start of Phase 2* by reading the Spark `v4.1.4` source (commit
  `45b9b176e6e2`, `sql/core/.../execution/streaming/operators/stateful/statefulOperators.scala`):
  rows behind the watermark are removed with `filterNot` and only counted in
  `numRowsDroppedByWatermark` (`:504-512`); the late test is `event_time <= watermark`
  (`:642-648`); streaming dedupe (`dropDuplicates`, `dropDuplicatesWithinWatermark`) applies
  that filter before dedupe (`:1308-1311`). No side output exists, so Phase 2 routes late rows
  to its own table (D2.4).
- **Oracle (Phase 4) with lateness.** Late events are Kafka-confirmed, so they stay in the
  manifest's delivered ids, totals and checksum; v3 only annotates them. The raw layer must
  contain every one of them (`make verify`, unchanged). For a watermark-gated layer the rule
  becomes: `accepted + late table == confirmed`, no overlap, and anything missing from
  `accepted` must be a `may_drop` event.
  *Built in Phase 2:* R1-R3 (D2.4) and R4/R5 (D2.5) are this rule, with silver as `accepted`.

**Manifest v3** (v1 and v2 stay readable; unknown versions are rejected)
- `pacing`: mode, `time_scale`, `assumed_watermark_s`, `late_fraction`, `late_too_late_share`,
  both band definitions, and what the send loop measured (`sent`, `future_events`,
  `max_ahead_ms`, `max_behind_ms`).
- `late_counts`: delivered late events per band. Always written.
- `late_events`: one entry per delivered late event, in send order: `event_id`, `match_id`,
  `delay_ms`, `band`, `expected`, `stream_lag_ms`. Only delivered events are listed.
- The list is left out (`null`) in two cases, and `late_events_omitted_reason` says which:
  `no_manifest_ids` (`--no-manifest-ids`) or `too_many_late_events` (more than 100,000, about
  20 MB of JSON).
- *Why a new version for an additive change:* the reader rejects unknown versions on purpose,
  and the version tells a reader what a missing entry means.

What the reader (`common/manifest_reader.py`) returns, and what it means:

| Manifest | `pacing` | `late_events` | Meaning |
|---|---|---|---|
| v1, v2 | `None` | `None` | lateness was **not recorded**; nothing can be concluded |
| v3, list present | set | mapping, possibly empty `{}` | an event **not in it was on time**; `{}` = nobody was late |
| v3, list omitted | set | `None`, reason set | counts known (`late_counts`), individual events not |

Never treat `None` as "on time": the e2-era v2 fixture is a run that *did* send late events
and has no record of them.

**Guardrails**
- The send loop counts events sent before their `event_time` (`future_events`, WARNING if > 0).
- `make timing-check MANIFEST=...` is the independent check: it reads the run back from Kafka
  and compares `CreateTime` with `event_time`. Tolerance 1 ms, because both timestamps are
  whole milliseconds, so rounding alone can differ by 1 ms. Measured on this machine: 0 ms.
- Seed reuse: if a manifest for the same seed already exists, the simulator logs a WARNING
  (it does not fail, because sending duplicates on purpose is a valid test, D1.6).
- `make verify` rebuilds the Spark image first (cached), so it never runs a stale reader.

**Known limits**
- All events are held in memory and sorted (unchanged). Fine for tests; large benchmarks will
  need streaming generation.
- A very large realtime run starts slightly behind, because the plan is built after "now" is
  taken. `max_behind_ms` shows it.
- Out of scope, Phase 4: injected duplicates and shuffled order (they will reuse the schedule).
  *Phase 2 note:* `make smoke-dupes` re-sends a whole seed (D2.3); duplicates of single events
  and shuffled order are still Phase 4.

---

## Phase 2: Delta, dedupe, watermark, idempotent MERGE

### D2.1 Delta Lake pin: `io.delta:delta-spark_4.1_2.13:4.4.1` (slice 1, compatibility gate)

**Decision.** Pin Delta 4.4.1, Spark-4.1 build. The jars are baked into the image at build time
(like the Kafka connector, D1.12). pip `delta-spark==4.4.1` provides only the Python API
(`delta.tables`); `configure_spark_with_delta_pip` is not used, so nothing downloads at runtime.
- **Not** the unsuffixed `delta-spark_2.13`: in Delta 4.4.x that artifact is built for Spark 4.2.
  C1 fails if any `delta-spark_2.13-*` jar is on the classpath.
- Session settings: `spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension`,
  `spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog`. Both are
  static (set before the session starts), so `tests/spark/conftest.py` sets them for all tests.

**Gate result (2026-11-18): `make delta-compat` PASS, all 14 checks, about 218 s**
(`streaming/delta_compat_check.py`; temp folders in the container's `/tmp`, `./data` read-only).

| Check | Result |
|---|---|
| C1 versions | Spark 4.1.4, Scala 2.13.17, Java 17.0.21, pip delta-spark 4.4.1; `DeltaLog` loaded from `delta-spark_4.1_2.13-4.4.1.jar` |
| C2 classpath | 299 jars, 13 added. Added jars: 0 same-name, 0 duplicate classes. Jackson aligned. Lock verified. Details below |
| C3 create | 3 rows; `engineInfo` = `Apache-Spark/4.1.4 Delta-Lake/4.4.1` |
| C4 MERGE twice | 5 rows, then 5; the replay wrote **no new version** |
| C5 pruning (R) | insert-only MERGE reports no file-skipping metrics (see facts) |
| C6 checkpoint | `00000000000000000010.checkpoint.parquet` after 12 commits; fresh read 12 rows |
| C7 numRecords | live `add.stats.numRecords` sum == `count()` on 4 tables, incl. a DELETE |
| C8 sink | 3 + 2 batches, 50 rows, 50 distinct; `txn` versions 0..4, one stable `appId` |
| C9 sink replay | deleted `commits/4`: batch 4 re-ran, Delta version stayed 4, still 50 rows |
| C10 foreachBatch | Delta source 31 rows (23 distinct, dups inside and across commits) -> target 23 |
| C11 fB replay | deleted `commits/3`: batch 3 re-ran, MERGE wrote no version, target still 23 |
| C12 event order | 11 progress events (6 sink, 5 foreachBatch), 0 violations |
| C13 log scan | 0 linkage/class-loading errors (LinkageError family + ClassNotFoundException) |
| C14 Jackson | jdk8 module 2.21.2 on databind 2.21.2: `Optional` written and read back correctly |

**pip.** pip's own resolution (dry run in the old image) added exactly `delta_spark 4.4.1`,
`importlib_metadata 8.7.1`, `zipp 4.1.2`; all three are pinned. Two gates:
- *Every build:* `docker/spark/pip_gate.py` fails the build unless `pip freeze` equals
  `requirements/spark.txt` exactly (nothing moved, nothing unpinned) and pyspark is 4.1.4.
- *Slice 1, one-off:* `pip freeze` of the old and new image differ only by those three added
  lines; all 7 old lines, including `pyspark==4.1.4`, are unchanged.

**Jar set** (three `fetch_jars.sh` runs: Kafka, Delta, Jackson; list in `/opt/valkyrie/jars-*.txt`)
- Added by Delta: `delta-spark_4.1_2.13`, `delta-storage`, `delta-kernel-api/defaults/unitycatalog`
  (4.4.1), `unitycatalog-client/hadoop` (0.6.0), `javax.annotation-api` 1.3.2. Plus
  `jackson-datatype-jdk8` 2.21.2. The Kafka set is unchanged from D1.12. 13 added jars in total.
- **Excluded from the Delta resolution** (`--exclude-packages`), because the name-based skip
  skips a jar but still adds that jar's own dependencies (WHAT_BROKE):
  - `commons-logging` 1.3.0 (via `hadoop-client-runtime`): 5 of its classes are also in Spark's
    `jcl-over-slf4j`, so which copy wins would depend on the order of `jars/*` on the classpath,
    and Java does not specify that order. Its other 22 classes are JCL's own backends (e.g.
    `impl.LogFactoryImpl`, `impl.Log4jApiLogFactory`). Stock Spark 4.1.4 has never shipped
    them. A scan of all jars found one reference: the *string* `...impl.Jdk14Logger` in
    `hadoop-client-runtime`'s shaded Jetty `JettyLogHandler`, already there before Delta.
  - `shims` 0.9.25 (via RoaringBitmap 0.9.25): its only class, `ArraysShim`, is in Spark's
    `RoaringBitmap-1.3.0`. RoaringBitmap 0.9.25 itself was skipped.
  - `jackson-datatype-jdk8` 2.13.5 (via Delta Kernel): replaced by 2.21.2, see below.
- **Jackson alignment.** All 7 jars with real `com/fasterxml/jackson` classes are 2.21.2, except
  `jackson-annotations` 2.21. Since 2.20 Jackson versions annotations as major.minor only
  (Maven Central lists 2.20, 2.21, 2.22 and no 2.21.x). C2 enforces exactly this rule.
  Embedded Jackson metadata in `hadoop-client-runtime` (2.12.7) and `parquet-jackson`
  (2.19.2) belongs to relocated classes; it is printed, not checked.
  - *Why aligned:* Jackson modules should match databind's version. The probe passed with both
    2.13.5 and 2.21.2, so this is consistency, not a fix for an observed failure.
  - *Who uses it:* only Delta Kernel (`JsonMetadataDomain`, `MetricsReportSerializer`). C14 found
    that none of these classes were loaded during C3-C12 (path tables, MERGE, streaming).
  - *Accepted risk:* Delta Kernel was compiled against Jackson 2.13.x. A Jackson API change
    that Kernel relies on would surface only on a Kernel code path we do not exercise yet.
- **Skips where Spark's version wins** (Delta declared a newer one): commons-pool 1.6 -> 1.5.4,
  log4j 2.25.3 -> 2.24.3, jsr305 3.0.2 -> 3.0.0. C13 found no linkage errors. This is verified
  **only on the code paths C3-C14 exercise** (path tables, MERGE, checkpoints, the streaming
  sink and source, `foreachBatch`, the Jackson probe). A Delta code path that needs an API only
  the newer version has would fail at runtime, and the gate would not have seen it.
- Image size: 1,501.6 MB -> 1,529.2 MB (+27.5 MB).

**Classpath baselines (stock pip pyspark 4.1.4, measured in slice 1).** C2 fails only on
problems involving jars we add. Stock findings are printed, compared with these baselines, and
only WARN on drift, so a Spark upgrade gets noticed without breaking the build.
- 1,364 duplicate classes in 7 jar groups of Spark's own jars (735 ORC shaded protobuf, 382
  shaded fastutil in parquet-column/hadoop, 180 jdo, 42 java-diff-utils/scala-compiler, 18
  jta/transaction-api, 4 jline/leveldbjni, 3 hive-common/storage-api). Ignore list for added
  jars: only Spark's empty `org/apache/spark/unused/UnusedStubClass`.
- 2 same-name pairs: `hive-shims-0.23-2.3.10` / `hive-shims-2.3.10` (a misread name, see the
  next point), `jline-2.14.6` / `jline-3.29.0-jdk8` (groupIds `jline` vs `org.jline`).

**File-name rule limitation (fetch_jars.sh skip logic and C2).** The artifact name is the file
name before the first `-<digit>`. That misreads names with a digit after a dash:
`spark-sql-kafka-0-10_2.13-4.1.4.jar` -> `spark-sql-kafka-0`, `hive-shims-0.23-...` ->
`hive-shims`. C2 now audits every add/skip decision against the real coordinate recorded from
Ivy's cache. In this build 2 of 45 names were misparsed (both Kafka connector jars), and **0
decisions changed**: with the real name they would still be added. 10 skips could be
confirmed only by name (Spark's jar has no `pom.properties`); all 9 distinct pairs share 100%
of the fetched jar's classes with Spark's jar (one-off check). 10 skips but 9 pairs, because
`hadoop-client-runtime-3.4.2` is skipped twice (Kafka list and Delta list, same Spark jar).

**Integrity: Ivy does not verify checksums; a SHA-256 lock does.**
- Tested in the image: Ivy (via `spark-submit --packages`) accepted a jar whose `.sha1` was all
  zeros, from a `file://` repo and over HTTP. Over HTTP it never even requested the `.sha1`.
  Ivy's default `ivy.checksums=sha1,md5` has no effect on this path.
- Resolvers (from Ivy's "tried" list for a missing artifact): `local-m2-cache`
  (`file:~/.m2`), `local-ivy-cache`, `central` (`https://repo1.maven.org/maven2/`),
  `spark-packages` (`https://repos.spark-packages.org/`). Network resolvers are HTTPS only; all
  44 jar downloads in the build log were `https://`. The two local caches are empty in a fresh
  build container.
- **Lock:** `docker/spark/jars.sha256` lists every jar `fetch_jars.sh` adds (sha256, file,
  group:artifact:version). After the three fetches, `jars_lock.py verify` fails the build on a
  hash or coordinate mismatch, an unlisted jar, or a listed jar that was not added. A passing
  build writes `/opt/valkyrie/lock-verified.txt`, and C2 fails without it.
- **Regenerating on purpose:** `make jars-lock` builds a separate tag with verification off,
  hashes the added jars, downloads Maven Central's published `.sha1` for each over HTTPS
  (Python, certificate checked, `http://` refused), prints the comparison and writes the lock
  only if all match. First run: 13 of 13 equal. An upgrade is then a reviewable diff.
- *Trust model:* trust on first use, cross-checked with Central's `.sha1` (same origin as the
  jar). This protects against anything that changes later (a replaced artifact, a resolver
  drifting to another version or dependency). It does not protect against a compromise that
  was already present when the lock was generated. Signature (`.asc`) checks would; not done.

**Recorded facts for later slices**
- Delta sink idempotency (D1 bronze): every sink commit carries `txn(appId = query id, version =
  batch id)`. On replay the sink logs `DeltaSink: Skipping already complete epoch N` and writes
  nothing (C9).
- Delta source offset (D8 catch-up): `{"sourceVersion":1,"reservoirId":"<table id>",
  "reservoirVersion":V,"index":I,"isStartingVersion":true|false}`.
- MERGE `operationMetrics` keys (22): `numSourceRows`, `numTargetRowsInserted`,
  `numTargetFilesAdded/Removed`, `numTargetRowsMatchedUpdated`, `numTargetBytesAdded`,
  `executionTimeMs`, `scanTimeMs`, `rewriteTimeMs` and others (full list in the report).
- **An insert-only MERGE that inserts nothing writes no commit** (C4, C11). Code that reads
  "the version this batch produced" must handle "no new version".
- **Insert-only MERGE has no file-skipping metrics** (`numTargetFilesBeforeSkipping/
  AfterSkipping` absent in C5). Pruning evidence for D2 must come from somewhere else in slice
  3, e.g. the query plan or scan metrics. UNVERIFIED which. *Resolved in slice 3 (D2.3):*
  Spark's SQL execution metrics of the MERGE's target scan.
- Checkpoints are classic `<v>.checkpoint.parquet` every 10 commits, plus `_last_checkpoint`.
- `DELETE` rewrote files (2 removes) and made no deletion vectors: they are off by default
  here. The Delta-log count in slice 2 still subtracts `deletionVector.cardinality`, in case
  they are turned on later.
- D1.15 holds for Delta: at every progress event, `commits/N` and the batch's Delta version
  already existed (Delta sink and `foreachBatch`).

**Not verified (limits of this gate)**
- `availableNow` runs few, small batches: C12 shows the order, it is not a stress test.
- Deletion vectors (and RoaringBitmap 1.3.0 under Delta's 0.9.25 API), Unity Catalog and Delta
  Kernel code paths were not exercised.

### D2.2 Bronze Delta table replaces raw Parquet (slice 2)

**Decision.** The Phase 1 job becomes `streaming/bronze.py`. It writes Kafka to an
**append-only Delta table** `data/lake/bronze/game_events`, partitioned by `ingest_date`
(D1.9), with a new checkpoint `data/checkpoints/bronze` and status file
`data/status/bronze.json`. `to_raw_rows` is byte-for-byte the Phase 1 code. Bronze still holds
**one row per Kafka message**, so duplicate events stay visible (D1.14) until silver (slice 3).
The Phase 1 Parquet, checkpoint and status file are left on disk untouched; tag `phase-1` keeps
the code. Env: `BRONZE_PATH`, `BRONZE_CHECKPOINT_PATH`, `BRONZE_ALLOW_REBUILD` (the `RAW_*`
names are gone).

**Table created explicitly, `delta.appendOnly = true`.** At start-up the job creates the table
if absent (`DeltaTable.createIfNotExists`, schema = `to_raw_rows` output with every column
nullable) and then checks, on every start, that it is partitioned by `ingest_date` only and is
append-only. Otherwise it exits 2.
- Why: bronze is the record of what Kafka delivered. Delta itself now refuses `UPDATE`,
  `DELETE` and row-removing `MERGE`, and the Delta-log count below can treat a data-changing
  `remove` as an error.
- All columns nullable: a DataFrame write would create them nullable too; NOT NULL would only
  make Phase 5 and replays stricter. R0 and `parse_ok` already cover the key columns.
- Tested (`tests/spark/test_bronze_table.py`): `DELETE` and `UPDATE` refused; **`OPTIMIZE`
  works** (its removes are `dataChange=false`); **adding a nullable column works** three ways
  (`ALTER TABLE ... ADD COLUMNS`, then an append without the column, an append that fills it,
  and a `mergeSchema` append with another new column). The start-up check accepts the grown
  table, because it only creates when no table exists.
- Cost: a deliberate delete (e.g. GDPR) first needs `ALTER TABLE ... SET TBLPROPERTIES
  (delta.appendOnly = false)`, a visible, logged step.

**Start-up guard, both directions** (`streaming/start_guard.py`; first built as a one-way
checkpoint-reset guard in slice 2, extended in the slice 2 follow-up). Before the table is
created or touched, the job compares the checkpoint with the table. On a mismatch it logs
`start-up refused` (ERROR) and exits 2. `BRONZE_ALLOW_REBUILD=1` overrides it with a WARNING
(`REBUILD: ...`).
- **One rule.** Let C = the checkpoint's newest `commits/N`, P = its newest `offsets/N`,
  Q = its query id (`metadata`), and T = the table's newest `txn` version with `appId == Q`.
  Start only if **T == C**, or **T == C + 1 with P >= C + 1**. With no batch in the
  checkpoint (P missing), start only if the table has no rows.
- **Why one *ahead* is legal and one *behind* is not.** For each batch N the order is
  `offsets/N` -> Delta commit with `txn(Q, N)` -> `commits/N` (D1.15, C12). A crash between
  the last two leaves T = C + 1. Spark then re-runs N, and the sink skips it ("Skipping
  already complete epoch"); tested by deleting `commits/1`. T < C cannot happen, because
  `commits/N` is written only after the Delta commit, and the sink commits a `txn` even for
  a batch with zero output rows (tested). So "behind" always means the table lost commits
  (e.g. restored from an older copy).
- **What it catches:**

  | Case | T vs C | Why starting is wrong |
  |---|---|---|
  | checkpoint missing/reset, table has data | no batches | new query id: Delta's `txn` cannot match the old batches, so every message would be appended again (below) |
  | table deleted, checkpoint kept | T missing | Spark resumes at the checkpoint's offsets: every row before them is silently gone |
  | table replaced by another (no txn for Q) | T missing | same |
  | table restored from an older copy | T < C | batches T+1..C would be lost |
  | another writer used Q as `txnAppId` | T > P | the table claims batches the checkpoint never planned |
  | batch 0 planned, not committed; table has another query's data | T missing, C missing | same as a reset |

- **Why Delta's `txn` cannot protect a checkpoint reset.** The sink's idempotency (D2.1, C9) is
  a lookup: "does the table already have `txn(appId = this query's id, version = this batch
  id)`?" The query id is stored in the checkpoint. A new or emptied checkpoint makes Spark
  generate a **new query id**, so every old `txn` entry has a different `appId` and nothing
  matches. Batch 0 of the new query re-reads the topic from `earliest` and Delta appends all
  of it again. `txn` protects replays *within* one query, not a reset that creates a new one.
  Afterwards R0 would show it, but by then every message is in bronze twice, and append-only
  makes the clean-up a deliberate operation.
- **Reading T.** `common/delta_log.latest_txn_in_commits` scans commit JSONs from newest to
  oldest (a query's txn version only grows, so the first hit is the maximum). If log cleanup
  (30 days by default) has removed older commits and none of the remaining ones has it, the
  job reads the newest Delta checkpoint Parquet with Spark, where `txn` actions are kept.
  Tested by deleting commits 0..10 after a checkpoint at version 10.
- Tested in Spark (`tests/spark/test_bronze_table.py`), each state created for real: fresh
  (no table / empty table); refused with no batches (missing checkpoint, `metadata` only,
  empty `offsets/`); normal resume; T = C + 1 after deleting `commits/1`, then a re-run that
  writes nothing; table deleted; table replaced; table restored from an older copy; T ahead
  (a write with `txnAppId = Q, txnVersion = 5`); a zero-row batch still commits its `txn`;
  T found in the checkpoint after log cleanup; `run()` returns 2 without starting a query;
  the override. The pure decision table has one unit test per branch
  (`tests/unit/test_start_guard.py`).
- Live (2026-11-19, first version of the guard): a one-off container with
  `BRONZE_CHECKPOINT_PATH=/data/checkpoints/bronze_guard_demo` against the populated table
  exited 2, created no checkpoint folder, and wrote no commit.

**R0: `(kafka_topic, kafka_partition, kafka_offset)` is unique in bronze** (parent plan D6).
`verify_manifest` reports `duplicate_kafka_offsets` over the whole table, and any value > 0 is
FAIL (duplicate event ids are only reported, as before). It checks that no Kafka message is
stored twice, over the whole table and across restarts. That every message of a run is there
is a separate check, per run, against its manifest.
- A row with a NULL `kafka_topic`, `kafka_partition` or `kafka_offset` also fails R0
  (`null_kafka_offset_rows`). Every Kafka message has all three, so such a row cannot be tied
  to one message. It is counted separately because SQL `DISTINCT` treats NULLs as equal and
  would hide two such rows as one.
- **Known limit: false positives after a topic is deleted and recreated.** Offsets restart at
  0, so new messages reuse `(topic, partition, offset)` keys already in bronze and R0 fails
  although nothing was written twice. Bronze does not store Kafka's topic id. Until it does,
  recreating the topic means starting a new bronze table.
- Naming: `e2e/restart.py` uses "R0" for the pre-stop `run_id`. That is unrelated; the docstring
  says so.

**verify reads Delta at one pinned version.** It takes the newest version first and reads
everything with `versionAsOf` that version (`table_version` in the report), so all numbers come
from one snapshot. `--versions V0,V1` adds time-travel row counts. Report keys renamed:
`total_rows`, `unparsed_rows` (were `parquet_*`). Runs in `spark-tools` with `./data`
read-only: **reading Delta wrote nothing** (VERIFIED 2026-11-19: `_delta_log` listing unchanged,
no error on the read-only mount). `--layer` was added in slice 3 (D2.3).

**smoke-restart on Delta (evidence_version 2).** The status-file checks (stop, baseline, first
batch, no re-read, no skip) are unchanged. Replaced and new:

| Check | How |
|---|---|
| delta log rows == run | `common/delta_log.appended_between(V0, V1)`: sum of `add.stats.numRecords` (dataChange=true) in commit JSONs V0+1..V1 == run messages |
| delta log == spark time travel | Spark `count()` at V1 minus at V0 (verify `--versions`) == the log delta. Catches a bug in our log parser. |
| txn appId == query id | every commit in (V0, V1] has exactly one `txn`; `appId` == Q0, the query **`id`** (stable, from the checkpoint), not the `runId` (new per start); versions == post-restart batch ids with rows |

- The log reader fails loudly (exit 5, "cannot prove") on a missing commit file, an `add`
  without `numRecords`, a data-changing `remove` or a deletion vector. It never counts 0.
- Why the Phase 1 "footers == committed" check is gone: a Parquet file could exist without
  being committed; a Delta data file counts only if a commit JSON lists it, and we read only
  commit JSONs.
- The evidence file prints both ids (`txn_identity`: `query_id`, `run_id_before`,
  `run_ids_after`, `txn_app_ids`, `txn_versions`).
- Phase 1 evidence (version 1) is refused by `--check-evidence` with exit 2 and a pointer to tag
  `phase-1`.
- `common/delta_log.py` is stdlib only (laptop side, D1.16). `read_commits`, `reconcile` and
  `txn_actions` moved there from the slice 1 gate (one copy); `make delta-compat` still PASSes
  with them (2026-11-19, 245.5 s, all 14 checks). `e2e/parquet_count.py` was removed, and in
  the follow-up `pyarrow` was dropped from `requirements/dev.txt` (nothing imports it; unit
  tests pass in a fresh venv without it).
  *Updated in Phase 2 slice 7:* "nothing imports it" stopped being true in slice 6
  (`e2e/faults_check.py` and its unit test import pyarrow), and the pin was not re-added, so a
  fresh clone failed `make test-unit`. `pyarrow==26.0.1` is pinned again (WHAT_BROKE).

**Measured (2026-11-19, laptop, WSL2; single runs, not benchmarks)**

| What | Value |
|---|---|
| First start, batch 0 (whole topic) | 7,085 rows, 6 files, trigger 6.65 s |
| Start-up: "starting" log -> "bronze table ready" | 17.7 s first start (incl. create), 18.4 s on restart (guard + table check, first Delta use in the JVM; split not measured) |
| `make verify` seed 501 (bronze) | 13/13 ids, 26 rows, 13 duplicates reported, R0 0, PASS, 47 s |
| `make smoke` | PASS, 13/13, 64.3 s total, catch-up 15.3 s (slice 1, Phase 1 job: 46.2 s) |
| `make smoke-restart` | PASS, all 9 checks, 93.5 s total, caught up 34.6 s after restart; V0 2 -> V1 3, +12 rows |
| Spark container memory | 1.09 GiB after batch 0; 1.36 GiB after smoke + restart (limit 3 GiB; Phase 1 measured 626 MiB on tiny data), as `docker stats` reports it; not broken down |
| Bronze on disk | 1.4 MB for 7,110 rows; checkpoint 84 KB |
| `make test-spark` | 36 tests, 566 s (the 13 bronze tests are about 4.5 min of it) |

### D2.3 Silver: one row per `event_id`, insert-only MERGE (slice 3)

**What it is.** A second streaming query in the same Spark process reads the bronze Delta
table (Delta source) and writes `data/lake/silver/game_events`: Delta, partitioned by
`event_date` (UTC date of `event_time`), `delta.appendOnly=true`, created explicitly at start-up
(same pattern as bronze, D2.2). Per micro-batch (`streaming/silver.py`, `foreachBatch`):

1. **Key check (D9):** `parse_ok AND event_id IS NOT NULL AND event_time IS NOT NULL`. Other rows
   are excluded and counted per reason (`excluded_unparsed`, `excluded_null_event_id`,
   `excluded_null_event_time`, `excluded_total`; one row can hit several reasons).
2. **In-batch dedupe:** per `event_id` keep the lowest `(kafka_topic, kafka_partition,
   kafka_offset)`. That key is unique in bronze (R0), so a replay keeps the same copy: the
   first send.
3. **MERGE bounds** from keyed rows only: `[min(event_date) - H, max(event_date) + H]`,
   H = `DEDUPE_HORIZON_DAYS` (7). No keyed rows: no MERGE.
4. **Insert-only MERGE:** `ON t.event_id = s.event_id AND t.event_date BETWEEN DATE'lo' AND
   DATE'hi' WHEN NOT MATCHED THEN INSERT *`. A replayed batch finds every id and commits
   nothing (C4/C11).
5. **One control row per batch**, also for zero-row and all-keyless batches, in
   `data/lake/_control/silver_batches` (Delta, appendOnly), written as a plain append with
   `txnAppId = silver query id`, `txnVersion = batch id`. A replay writes nothing.

**Two idempotency mechanisms, on purpose (parent plan D5).** Silver rows are
**insert-if-absent** (step 4): it does not depend on the batch id, so it also holds after a
checkpoint reset. Control rows use **`txnAppId`/`txnVersion`**: Delta's documented pattern
(Delta docs, "Table streaming reads and writes", section "Idempotent table writes in
foreachBatch", docs.delta.io, page delta-streaming.html). A control row has no natural key,
its idempotency should follow the batch, and the start-up guard reads that txn. The txn
options are used only for this append, never for a MERGE. The Databricks rules for
foreachBatch are followed: no exception is caught or retried inside `process_batch` (only
`try/finally` to unpersist), and `txnVersion` is the batch id Spark passes in. Tested:
replaying a batch from the stream (delete `commits/C` and its `.crc`, re-run) leaves exactly
one control row for C, batch ids 0..C, and the batch's silver row once.

Silver columns: the event fields, `event_date`, the kept copy's Kafka lineage, bronze
`ingest_time` (as `bronze_ingest_time`), `silver_query_id`, `silver_batch_id`,
`silver_inserted_at`. Not copied: `raw_value` and `parse_ok` (bronze keeps the raw message).
The claim is **effectively-once**: silver is insert-if-absent by `event_id` within the date
window, so a replayed batch, or a full re-read of bronze after a checkpoint reset, never adds a
second row for an id. It is not "exactly-once processing".

**The NULL-bound rule (D9), enforced in one place.** In the planning spike, `BETWEEN NULL AND
NULL` made the whole ON clause NULL and **re-inserted an id already in the table** (1,002 ->
1,003 rows). So `streaming/silver_merge.py` (stdlib) builds the bounds and the ON clause:
None, a `datetime` (a subclass of `date`), `min > max` or a negative horizon raise
`MergeBoundsError`; only `DATE'YYYY-MM-DD'` literals rendered from `date` objects reach the SQL.
Min/max come from keyed rows only, so a NULL `event_time` cannot reach them. If keyed rows
existed and a bound were still None, the batch fails, the query stops and nothing is written.
Tests: unit tests per case; Spark tests for the all-keyless batch (no MERGE, no silver commit),
the per-reason counts, a forced missing bound (fails, writes nothing), and a **hazard
regression test** that runs the NULL-bound MERGE and asserts that it duplicates. If a future
Delta changes that, the test says so.

**Known limit (parent plan D2):** two copies of one id more than H days apart (re-stamped
`event_time`) are both inserted. A Spark test documents it. Verify reports the largest spread
and says "not checkable" when it exceeds H. Today's largest spread is 0 days.

**MERGE pruning evidence.** Insert-only MERGE has no files-skipped metric in Delta's
`operationMetrics` (slice 1). Evidence comes from **Spark's SQL execution metrics** (public
REST API, `common/spark_rest.py`): the target `Scan parquet` node of the MERGE execution reports
`number of files read` and `number of partitions read`. The independent expectation is the
number of live files whose `event_date` is in `[lo, hi]`, counted from the Delta log
(`common/delta_log.live_files_in_range`) at the version before that MERGE.
- Spark test (10 date partitions, 1 file each, a batch in 2 of them, H = 0): **files read 2 ==
  files in window 2 < 10 live**, partitions read 2. VERIFIED.
- Live (`make smoke`, SUMMARY `merge_scan`): read 4 files, 4 in window, 4 live; smoke-dupes: 6,
  6, 6. Correct, but **no pruning is visible yet**: all keyed data spans 2026-11-14..19, inside
  every window. Phase 10 measures it at 1-50M rows. Limit: only `Scan parquet` nodes are
  counted (the MERGE source is a persisted micro-batch, not a Parquet scan), and a batch
  running while the orchestrator reads can mismatch; then `matches_log` is false (never PASS).

**Silver start-up guard: the same rule as bronze, with the control table as `txn`.** C = the
silver checkpoint's newest `commits/N`, T = the control table's newest txn version for the
checkpoint's query id. Start only if T == C, or T == C + 1 with P >= C + 1 (the same
`decide()` as bronze). Order per batch: `offsets/N` ->
MERGE -> control row with `txn(Q, N)` -> `commits/N`. A crash after the control row, before
`commits/N`, leaves T == C + 1: the replay's MERGE finds every id and the control write is
skipped (tested by deleting `commits/C`, then re-running: no new silver or control version;
live with a SIGKILL in D2.6, `after_control`).
**T == C - 1 is never a normal state**: `commits/N` is written only after the control row, and
every batch writes one (condition: also zero-row and all-keyless batches, tested; the
streaming test asserts control batch ids == committed batch ids, including a batch after an
OPTIMIZE of bronze). So "behind" means the control table was restored from an older copy:
refused (tested), and so are a missing control table and a missing silver table while the
checkpoint has batches. Override: `SILVER_ALLOW_REBUILD=1` (WARNING). The same reasoning for
bronze is in D2.2 ("Why one ahead is legal and one behind is not").
- **Not refused: a reset silver checkpoint on a populated silver table.** Unlike bronze, this is
  safe by design: the new query re-reads bronze and every MERGE is insert-if-absent. It logs
  `silver rebuild from bronze (idempotent)` (WARNING). Spark test: same silver rows after a
  reset. Cost: one full re-read of bronze.
- Live: after smoke-restart the guard logged `resume` with committed 3, control txn 3.

**One process, two queries, and the failure policy (tradeoff).** `streaming/pipeline.py` is the
container's `CMD`. Both guards run before either query starts, so a refusal never leaves one
query running alone (exit 2). **If either query fails, the other is stopped and the process
exits 1** (`supervise()`, Spark test with a deliberately failing query). So **a silver failure
also stops bronze ingestion.** We accept that: the pipeline fails loudly instead of bronze
running on while silver silently falls behind, and nothing is lost because **Kafka's 7-day
retention is the buffer**. After a fix, bronze resumes from its checkpoint
(`failOnDataLoss=true` stops it if retention deleted unread data). The cost: one bad silver
batch pauses all ingestion until someone looks. The alternative (separate containers, bronze
keeps running) needs a second JVM (~1 GiB more on this laptop) and a lag alert (Phase 8).
`python -m streaming.bronze` still runs bronze alone.

**Status files v2 and the silver catch-up rule.** `streaming/status.py` stores a `source`
(`kafka` | `delta`). Delta offsets are kept as `{reservoir_id, reservoir_version, index,
is_starting_version}`; v1 files still read as `kafka`. One listener (`streaming/progress.py`)
routes by query name: `data/status/bronze.json`, `data/status/silver.json`. **Rule** (spike Q4,
and a Spark test against real offsets): a committed silver end offset `{V, i, not starting}`
means every bronze version < V is consumed, so silver has consumed version X iff V > X.
Conservative: an offset in the middle of X waits for the next batch, and a starting-version
offset never counts. The orchestrator waits for bronze (unchanged), reads bronze's current
version from its Delta log, then waits for silver.

**verify `--layer bronze|silver|all`** (default `all`). Silver always FAILs on missing run ids
(no late table yet), duplicate rows for the run's ids, **R3** (a duplicate `event_id` anywhere in
silver), **R7** (a NULL `event_id`/`event_time` in silver) and silver ids that bronze lacks.
Consistency is pinned to what silver has consumed: its newest committed batch C ended at bronze
version V, so bronze is read at V - 1, and silver rows from batches > C of the current query are
ignored. Then silver rows == distinct keyed bronze ids (only if no copies are > H days apart),
`sum(control.excluded_total)` == bronze keyless rows (R7), and control batch ids == 0..C. If the
preconditions do not hold it says "not checkable", never "pass".
*Updated in slice 4 (D2.4):* the late table exists now. Missing ids and duplicates are checked
over silver ∪ late (R1-R3), and the whole-table count is silver rows + late rows == distinct
keyed bronze ids.

**Measured (2026-11-19, laptop, `local[4]`, heap 2 GiB, container limit 3 GiB):**

| What | Result |
|---|---|
| First start (silver reads all of bronze, 10 files, in batch 0) | 7,110 rows in, 1 keyless excluded, 51 duplicates dropped, **7,058 inserted** (= distinct keyed ids, spike Q5) |
| Seed 501 | bronze 26 rows (13 duplicates reported), **silver 13 rows**, all 13 the lower offset / earlier `event_time`; verify `--layer all` PASS |
| `make smoke` | PASS 14/14 both layers, 92.8 s; silver caught up 17.3 s after bronze (corrected in the follow-up; first written as 7.3 s) |
| `make smoke-dupes` | PASS: 12 ids, bronze 24 rows, silver 12 rows all from the first send; the second copies came in a later silver batch (inserted 0), so the cross-batch MERGE did the work |
| `make smoke-restart` (evidence v3) | PASS, all 11 checks; silver resumed at bronze version 7 and added exactly the run's 13 ids |
| MERGE duration per batch (trigger 10 s) | batch 0: 4.6 s (7,110 rows); batches 1-4 (12-14 rows): 3.5-5.0 s |
| Whole silver batch (`addBatch`) / trigger | batch 0: 9.7 s / **13.9 s (over 10 s, Spark warned "falling behind")**; batches 1-4: 7.5-9.6 s / 7.6-9.9 s |
| Spark container memory (`docker stats`, peak) | first start 1.84 GiB, smoke 1.97, smoke-dupes 2.05, smoke-restart 2.00 (bronze alone: 1.09-1.36) |
| JVM heap peak / GC share (REST `/executors`) | 0.61-0.83 GiB / 0.3-0.5 % of uptime; no threshold crossed (2.5 GiB, 1.6 GiB, 10 %) |
| On disk | silver 712 KB, control 240 KB, silver checkpoint 100 KB |
| `make test-spark` / `make test-spark-fast` | 62 tests, 6 min 45 s / 33 tests, 3 min 42 s |

Honest reading of the timing: the MERGE itself is well under the trigger, but **a silver batch
of ~12 rows costs 7.5-9.9 s in total**, mostly fixed Delta overhead (several snapshot rebuilds
per batch, the aggregation, the control write). Silver keeps up at this rate, but it has almost
no headroom at a 10 s trigger. Not tuned in this slice. The likely lever is
`spark.databricks.delta.snapshotPartitions` (50 by default; 2 in the test session cut the Spark
suite from 14 to under 7 minutes). Changing it in the job is a decision for the next slice
(made in the follow-up below: 4).

**Slice 3 follow-up (2026-11-19): where a small silver batch spends its time, and
`DELTA_SNAPSHOT_PARTITIONS=4`.**

*Method.* A throwaway harness (not in the repo) called the real `process_batch` with the
job's settings (`local[4]`, 2g, 8 shuffle partitions) on copies of the live tables (silver v4,
control v5, bronze v8) in a one-off container. The pipeline was stopped, and no Kafka write was
made. The source was 12-row batches read as Parquet, like the Delta streaming source. There
were 5 "insert" batches (new ids) and 5 "no-op" batches (ids already in silver) after a
warm-up. Spark jobs came from the REST API (`/jobs`), bucketed by the step they were
submitted in. Each configuration ran in its own JVM, in the order default, 8, 4, default.

*Breakdown with Delta's default (median of 5, insert / no-op):*

| Step | Wall ms | Spark jobs | Tasks | Job ms | Of which snapshot rebuild | Driver time outside jobs |
|---|---|---|---|---|---|---|
| persist + counts/min/max | 443 / 394 | 4 / 4 | 7 / 7 | 121 / 88 | 0 | ~320 |
| MERGE | 1,768 / 4,658 | 5 / 8 | 64 / 176 | 924 / 3,618 | (inside MERGE jobs) | ~850-970 |
| control write | 4,121 / 4,042 | 4 / 4 | 114 / 117 | 3,379 / 3,374 | 3,011 / 3,005 | ~620 |
| whole `process_batch` | 6,823 / 9,108 | | | | | |

- **Counts and min/max are already one aggregation pass** (one `agg`, one action). Spark runs
  it as 4 short jobs from the same call site (1, 1, 2, 3 stages; 7 tasks), about 0.1 s of job
  time. Folding anything further would save at most a few hundred ms, so no change.
- The time goes to **Delta snapshot rebuilds with ~51 tasks** (one job of 2.7 s in the control
  write alone) and to the MERGE's own jobs. A no-op MERGE runs more jobs than an inserting one
  (8 vs 5).

*`spark.databricks.delta.snapshotPartitions` (median `process_batch` ms, insert / no-op):*

| Setting | Insert | No-op | Control step | MERGE tasks | Harness container peak |
|---|---|---|---|---|---|
| default (50), run 1 | 6,823 | 9,108 | 4,121 | 64 / 176 | 2.82 GiB |
| 8 | 4,022 | 4,491 | 1,795 | | 2.17 GiB |
| **4** | **3,253** | **3,910** | **1,553** | 18 / 38 | 1.75 GiB |
| default (50), run 2 | 6,505 | 8,441 | 3,954 | | 2.23 GiB |

The two default runs agree within 4.7 % / 7.3 % (the noise). Against their average, 4 cuts the
median by 51 % / 55 % and 8 by 40 % / 49 %. Rule agreed beforehand: apply the faster value if
it cuts at least 20 % and the default runs agree within 10 %. So **4**. (The harness container
also copied tables and built batch tables, so its peaks are not the job's.)

*Applied as one change:* env `DELTA_SNAPSHOT_PARTITIONS` (compose default 4; empty = Delta's
default; must be an int >= 1), passed to `build_spark` by `streaming/pipeline.py` and
`streaming/bronze.py`, logged at start-up. Nothing else changed. It applies to the whole
session, so bronze and silver both use it. `spark-tools` (verify) keeps Delta's default.

*Live, before (slice 3, snapshotPartitions 50) and after (4), 11-16 row batches, 3 x `make smoke`:*

| | Before | After |
|---|---|---|
| silver MERGE | 3.5-5.0 s (median 4.1) | 1.9-2.6 s (median 2.4) |
| silver whole batch (`addBatch`) | 7.5-9.6 s (median 8.7) | 4.3-7.6 s (median 5.3, -39 %) |
| silver trigger (10 s interval) | 7.6-9.9 s | 4.4-7.8 s |
| bronze `addBatch` | 4.0-4.2 s | 2.9-5.1 s (3 batches; no clear change) |
| silver caught up after bronze (orchestrator wait, starts when bronze has the run) | 17.3 s (smoke), 14.2 / 13.1 s (smoke-dupes), 12.1 s (restart) | 13.9, 11.7, 9.6 s (smoke 1-3) |
| Spark container peak (`docker stats`) | 2.05 GiB (slice 3 max) | 1.53 GiB |
| JVM heap peak / GC share | 0.83 GiB / 0.3 % | 0.55 GiB / 0.3 % |
| correctness | PASS | PASS x3, both layers; silver rows == distinct keyed bronze ids each time |

The slowest "after" batch (7.6 s) was the first one after the restart. Silver now has headroom
at a 10 s trigger. **Caveat for Phase 10:** a lower value means fewer, larger tasks when a big
table with a long log is rebuilt. On 2026-11-19 the logs were under 15 commits; after the last
silver fault run of slice 6 they were at versions 133 (bronze), 114 (silver) and 128 (control).
Re-measure at 1-50M rows.

### D2.4 Watermark W = 60 s, late table, snapshot rule (slice 4)

**What it is.** Silver now splits every micro-batch into **on-time** rows (to silver, as in
D2.3) and **late** rows (to `data/lake/silver/late_events`, Delta, appendOnly, not
partitioned). Nothing is dropped: a late row is kept, in its own table. Code:
`streaming/watermark.py` (pure rules), `streaming/silver.py` (`plan_batch`, `write_late`,
`write_silver`, `control_row`).

**The watermark, per batch N of the silver query with id q:**
- `m_k` = max over the keyed rows (D9) of batch k of `least(event_time, kafka_timestamp)`;
  rows without a Kafka time do not count. Stored as `batch_max_clamped_event_time`.
- `wm(N) = max{m_k : k < N, same q} - W`, or **-infinity** (`watermark_used = NULL`) if
  there is no `m_k`, **or if batch N starts inside the Delta source's initial snapshot**
  (`in_initial_snapshot = true`; the snapshot rule below).
- A keyed row is **late iff `event_time <= wm(N)`** (raw event_time). `wm` only goes up.
- W = `WATERMARK_DELAY_S`, default 60, recorded in every control row. Start-up refuses a W
  that differs from the W this query id recorded (not overridable): W can only change with a
  silver checkpoint reset (new query id). That keeps "same wm on replay" exact.

**Why the clamp.** A row with a future event_time would otherwise push the wm ahead and route
normal rows to late. The clamp caps it at the producer's Kafka CreateTime. Measured on the live
bronze (2026-11-19): 5,419 of 7,202 rows have Kafka time < event_time, by up to 3,157 s, all
sent before Phase 1e2 (burst mode sent events from the future, D1.7c). Every row sent since
2026-11-15 11:00 has Kafka time >= event_time. So for current runs the clamp triggers only in
tests; on the live data it matters when silver re-reads those old rows after a reset. `least()`
skips NULL arguments in Spark 4.1.4 (pinned by a test), which is why a NULL Kafka time is
excluded explicitly instead of relying on `least`.

**The snapshot rule (found in condition C3, fixed with option A).** Silver reads at most
`SILVER_MAX_FILES_PER_TRIGGER` bronze files per batch (default 1000, which is Delta's own
default when nothing is set; now explicit). This also holds for the initial snapshot that a
new query (checkpoint reset) reads first: a reset re-reads bronze in many batches, not one.
Without a rule, batch 2 of a re-read would route older history to late. Rule: **no row is late
while silver re-reads bronze's starting snapshot.** Batch N is a snapshot batch if N == 0 or
`offsets/N-1` has `isStartingVersion: true`. It is the batch's START, not its end: measured with
Delta 4.4.1, the batch that reads the last snapshot files ends with `isStartingVersion: false`.
A missing or unreadable offset, or one without a boolean `isStartingVersion`, is never
defaulted: start-up refuses (exit 2), and inside a batch the batch fails and the pipeline exits
2. **Cost, written down:** a truly late row inside a re-read, or a tail row that shares a batch
with the last snapshot files, stays in silver.

**Write order per batch and why a crash between two writes is safe.** Plan (no writes:
snapshot status, wm, counts, dedupe, split, check `late + on-time == keyed_unique`), then late,
then silver, then the control row (txn), then Spark's `commits/N`. On a re-run, batch N gets the
same input (`offsets/N`), the same snapshot status (`offsets/N-1` never changes), the same wm
(control rows k < N never change, W is fixed) and so the same split; both data writes are
insert-if-absent and the control append is skipped by txn. Tested with a crash at each of the 4
boundaries (after the plan, after late, after silver, after the control row): the tables and
the control row equal a crash-free run on every field except `*_this_attempt`, `*_ms` and
`processed_at` (the attempt's wall-clock time), with exactly one control row. The same four
points were later hit live with a SIGKILL of the whole container (D2.6).

**Silver and late stay disjoint.** One class per id inside a batch (dedupe before split). A
late row whose id is already in silver is not inserted (`late_dup_of_silver`); the silver lookup
is pruned to the late rows' own dates +- H, so an old late row never widens silver's MERGE
window. An on-time row whose id is already in late is not inserted (`dup_of_late`; full scan
of late, which is small). This "check the other table, then insert" is safe because the silver
query is the only writer of both tables (Phase 3 replay must keep that rule). Horizon limit as
in D2.3: a silver copy more than H days from its late copy is not seen; verify's R1 reports it.

**Checkpoint reset.** The wm restarts at -infinity and stays there for the whole snapshot.
Rows already in late stay in late (tables are appendOnly; nothing moves); their on-time copies
count as `dup_of_late`. After a reset, S ∩ L = ∅, S ∪ L == all keyed bronze ids and no id
twice still hold, because every write is insert-if-absent and both tables are append-only.
Tested on a small stream (4 ids, one late, one keyless row:
`test_late_rows_replay_restart_recompute_and_checkpoint_reset`): after the reset both tables
are unchanged. Not kept: the same split as before. A clean re-split needs silver, late,
control and checkpoint reset together, which deletes data: never automatic.

**One-time upgrade of the live tables (Q1 (a)).** At start-up: missing control columns are
added with `ALTER TABLE ADD COLUMNS` (works on an appendOnly table, tested) and the late table
is created; both logged as WARNING `upgrade`. Old control rows have no `m_k`, so the wm stays
-infinity until the first upgraded batch records one. Refused (exit 2): the late table is
missing although this query already ran with a watermark ("missing after the upgrade"), or
any control row has `watermark_delay_s` ("the late table existed and is gone").

**Control columns added:** `in_initial_snapshot`, `watermark_delay_s`, `watermark_used`,
`batch_max_clamped_event_time`, `clamped_rows`, `late_rows`, `late_dup_of_silver`,
`late_inserted_this_attempt`, `late_merge_lo/hi`, `late_ms`, `ontime_rows`, `dup_of_late`,
`wm_read_ms`. `merge_lo/hi` now come from on-time rows only; `merge_skipped` means "no on-time
row to insert". Late table columns: silver's plus `watermark_used`, `lag_behind_wm_ms`.

**verify (R1-R3 moved into slice 4, Q3).** For the run's ids: R1 S ∩ L = ∅ (also over the
whole tables), R2 S ∪ L == C, R3 no id twice in silver or in late; whole tables: silver rows +
late rows == distinct keyed bronze ids. `|L|` is reported, not judged. R4-R6 and the
W-oracle check are slice 5. smoke, smoke-dupes and smoke-restart check silver ∪ late, because
back-to-back backfill runs can overlap in event time by more than W (a run spans ~100 s and
puts its last event at "now"); such routing depends on wall-clock gaps, so no test asserts it.

**Measured live (2026-11-19, after the upgrade; 1-13 row batches; 3 x `make smoke`,
`make smoke-dupes`, `make smoke-restart`, `make sim-late`).** Baseline = slice 3 follow-up
(`DELTA_SNAPSHOT_PARTITIONS=4`).

| | Baseline | Slice 4 |
|---|---|---|
| silver whole batch (`addBatch`), 11 batches | 4.3-7.6 s (median 5.3) | 6.1-15.6 s (median 8.9, +68 %); 3 of 11 over the 10 s trigger |
| of which: silver MERGE | 1.9-2.6 s (median 2.4) | 1.3-4.1 s (median 2.5) |
| of which: wm read (control table) | - | 0.8-2.3 s (median 1.4) |
| of which: late write (the one batch with late rows) | - | 1.4 s |
| first silver batch after a restart | 7.6 s | 15.6 s (upgrade start), 11.4 s (smoke-restart) |
| silver caught up after bronze (orchestrator wait) | 13.9, 11.7, 9.6 s | 22.6, 15.0, 16.2 s (smoke); 13.8 / 14.9 s (dupes); 15.2 s (restart) |
| Spark container peak (`docker stats`) | 1.53 GiB (slice 3 max 2.05) | 1.94 GiB (smokes + dupes), 2.03 GiB (sim-late); limit for this slice 2.26 |
| JVM heap peak / GC share | 0.55 GiB / 0.3 % | 0.72-0.74 GiB / 0.25-0.48 % |
| correctness | PASS x3 | every run PASS on both layers; silver + late == distinct keyed bronze ids each time |

Reading: the late path costs little when there are no late rows, but every batch now pays for
the wm read (a full read of the small control table, one file per batch) and an extra
anti-join count against late. The median stays under the 10 s trigger, with little headroom.
The control table grows by one file per batch, so we expected the wm read to grow too; the
timing follow-up below measured no growth up to 500 rows, and the cache fallback (keep the
running max in the driver, re-read once at start-up) was decided against for now.
In smoke-dupes the second send's batch routed 7 rows to late, all already in silver
(`late_dup_of_silver = 7`, nothing inserted): cross-run overlap, as predicted (plan section 1).

*Updated in Phase 2 slice 7 (final gate, 2026-11-20; `docs/evidence/phase2/gate/`):* the
first silver batch after a Spark start took 22.0 s in `make smoke` and 22.7 s in
`make smoke-restart` (`addBatch`), against 11.4 and 15.6 s in the table above. The cause was
not measured. Each gate run had only that one silver batch, so the "Revisit when" line below
has no steady batch to judge; read literally (median `addBatch` over 10 s), it is crossed. The
smoke's wm read was 2,937 ms, under that line's 3 s. The revisit is left to the Phase 10
benchmark, which the line already names.

**Timing follow-up (2026-11-19, measured with `bench/silver_steps.py` and
`bench/wm_probe.py`; method in the probes' docstrings).**
- **3-smoke median `addBatch` 10.7 s, 2 of 3 batches over the 10 s trigger** (9.3, 10.7 and
  12.2 s). Over 9 batches (13-21) the median was 9.1-9.3 s. A batch longer than the trigger
  is a delay, not a loss: the next batch starts when it ends.
- **Delta writes a checkpoint every 10 commits** (Delta's default). The silver commit that
  lands on one adds ~3 s to that batch's MERGE; the control commit that lands on one adds
  ~2 s to that batch's control write. The first batch after a start pays ~2 s of warm-up in
  the control write.
- **wm read**: no growth with the control table up to 500 rows (1.2-1.4 s after an append at
  1-10 rows and at 451-500 rows, in the probe). A read replays the last checkpoint plus at
  most 9 JSON commits (UNVERIFIED as the cause; the numbers agree). Decision: no cache, no
  anti-join change.
- **Revisit when** the median `addBatch` across a run is over 10 s, or `wm_read_ms` is over
  3 s, or at the Phase 10 benchmark (run `wm_probe.py` at 5,000 control rows).
- **Tried one aggregation for the plan step** (counts, m_N and split in one Spark action
  instead of two; 2026-11-20): 8 -> 6 jobs per batch, plan-count median -0.4 s (2,653 ->
  2,259 ms over 3 smokes each side), before-run spread 1.37 s, so within noise. **Reverted**
  by the rule set before measuring (keep only if the median drops by more than the
  before-run spread). Revisit in Phase 10. The test it added (a non-keyed copy with a lower
  offset does not hide the keyed copy) stays.

### D2.5 Oracle rules R4-R6, their gates, and `make smoke-late` (slice 5)

**What it is.** Verify (`streaming/verify_manifest.py`, pure parts in `streaming/oracle.py`)
now judges the late split, not only counts it. C = the manifest's delivered ids, S/L = silver
and late ids from C.
- **R4** `L ⊆ may_drop` (only very-late events may be routed). **R5** every keep id (on time
  or slight) is in S. R5 follows from R2 + R4; it is reported because it is the easiest to read.
- **R6** the job against its own control table, for every batch written since slice 4:
  R6a a late row has `event_time <= watermark_used` and that wm equals its batch's control
  wm; R6b a silver row has `event_time >` its batch's wm; R6c the recorded wm equals
  `max(m_k, k < N) - W` (NULL in the snapshot or with no m_k) and never goes down;
  R6d the recorded `m_k` is >= the clamped time of every row batch k inserted.
- Batches written before slice 4 (`watermark_delay_s` NULL; live: batches 0-7 of the
  first query) are counted and skipped, never judged.
- **Independence.** Verify writes the clamp and the wm formula again (about 40 lines) instead
  of importing the job's code, so a bug in the job cannot hide in its own check. Every rule
  has a tamper test that makes it FAIL (`tests/spark/test_verify_oracle.py`, 21 tests; the
  exact set of failing rules is asserted).
- **Honest limits.** R4/R5 come from the manifest, so they do not depend on the job. R6
  checks the job against what it recorded: R6d catches a recorded max that is too LOW for
  the rows a batch inserted, but not one that is too low for a duplicate copy the batch
  dropped, and nothing catches a max that is too HIGH except R6c's effect on the next wm.

**Two gates for R4/R5. Either one fails -> "not checkable: reason", never PASS, never FAIL.**
- **W check.** The manifest's `assumed_watermark_s` must equal the one W recorded in the
  control rows of every batch that inserted a run row. A v1/v2 manifest, an omitted
  `late_events` list, a pre-slice-4 batch, or two different Ws -> not checkable.
- **Isolation.** wm(N) is a max over ALL earlier batches, from every producer, so another
  run's rows can route this run's events (slice 4: smoke-dupes routed 7 rows of its second
  send). Exact condition, from the tables: `foreign_max < min_t + W`, where `min_t` = the
  earliest event_time of the run's keyed bronze rows and `foreign_max` = the largest clamped
  time of any other keyed bronze row. If it holds, a routed run event can only have been
  routed by the run's own rows, which is what R4/R5 judge. The clamp is EXACTLY the job's
  (`streaming/silver.py` `key_ok` and `clamped_event_time`): keyed rows only, and a row with
  a NULL Kafka time never counts, however far in the future its event_time is. Tamper tests
  pin both (a NULL-Kafka-time future row stays isolated; a future row counts only up to its
  Kafka time; equal to `min_t + W` is not isolated, 1 ms less is).
- **Isolation reads ALL foreign bronze rows, including rows written AFTER the run.** It is
  conservative by construction: if `foreign_max < min_t + W`, no foreign row can lift a wm to
  `min_t` or beyond, so a routed run event was routed by the run's own rows. It can say "not
  checkable" when it did not need to; it does not let another run's routing pass. So
  **re-verifying an old run after newer runs exist can say "not checkable"** (measured:
  smoke-late run 1 re-verified after five later runs, margin -2,773 s). The verdict that
  counts is the one from the run's own verify, and every e2e SUMMARY now records the R4-R6
  verdicts and both gates as of that verify.
- `make verify` exits 0 with "not checkable" printed; `make smoke-late` exits 2 (result
  "NOT CHECKABLE"). Back-to-back backfill smokes are often not checkable (their timelines end
  at "now"); that is printed, not judged.

**`make smoke-late`** (`e2e/smoke_late.py`, `simulator/config.late.yaml`: realtime x10,
4 matches, 30 % late, 20 % of those very late): one real run, then exact assertions from
`late_counts`, no fractions. Asserted (exit 1): `|S| = delivered - |L|`; every late event
found once; on time and slight: none in L, all in S; very: `L ⊆ very`, `|S ∩ very| +
|L ∩ very| = late_counts.very`; every run row inserted after the silver baseline batch.
Reported only: |L| as "x of y very events", per very event `event_time - wm`, G
(`processed_at - kafka_timestamp`), the slight margin, batch times. Warnings: no very event
routed, max G > 30 s, slight margin < 15 s.

**Measured (2026-11-20; 3 runs, Spark restarted only before run 1 by the image rebuild):**

| | run 1 | run 2 | run 3 |
|---|---|---|---|
| events (on time / slight / very) | 245 (176 / 53 / 16) | 260 (177 / 69 / 14) | 251 (195 / 39 / 17) |
| very routed (\|L\|) | 13 of 16 | 14 of 14 | 13 of 17 |
| slight routed | 0 | 0 | 0 |
| slight margin (min event_time - wm) | 34.2 s | 36.0 s | 34.6 s |
| G median / max | 16.2 / **40.6 s** | 14.1 / 25.1 s | 15.1 / 20.1 s |
| isolation margin | 2.4 h | 22 min | 4.9 min |
| silver batches, addBatch median / max | 27, 5.9 / 9.9 s | 25, 8.4 / 15.3 s | 32, 6.1 / 12.4 s |
| batches over the 10 s trigger | 0 | 9 | 2 |
| batches ending mid bronze version | 0 | 0 | 0 |
| total time | 7.6 min | 7.4 min | 9.0 min |
| container peak (limit below) | 2.593 GiB | 2.673 GiB (+0.080) | 2.661 GiB (-0.012) |
| `make timing-check`: events ahead | 0 of 245 | 0 of 260 | 0 of 251 |

- R4, R5, R6a-d PASS in all three; both gates checkable in all three. The late MERGE ran
  live in 10, 9 and 9 batches. Run 1's G max of 40.6 s is probably the first batch after the
  restart waiting for JVM start-up (UNVERIFIED: G is not reported per batch; runs 2-3,
  without a restart, stayed under 26 s). The D2.4 revisit trigger (median addBatch over 10 s across a run) did not fire.
- JVM peaks since the JVM started (Spark REST `/executors` `peakMemoryMetrics`): heap
  1.236 GiB, off-heap 0.447 GiB, GC 0.6-0.9 % of uptime. Inside the container the JVM's own
  memory was 2.37 GiB; page cache 11 MB.

**Memory stop line for smoke-late.** The slice 4 line, 2.26 GiB, was slice 3's peak plus
10 %, measured on short smokes. Run 1 crossed it (2.593 GiB) with the heap at 1.19 GiB and GC
under 1 %: a longer run lets the JVM (driver heap up to 2 GiB, `SPARK_DRIVER_MEMORY`) keep
more committed memory, which a peak from short runs does not predict. It was replaced by a
line tied to the container limit, **set before runs 2-3 and not changed after**: container
peak > 2.8 GiB (200 MB under the 3 GiB limit), or the peak growing > 0.1 GiB from one run to
the next with Spark not restarted (a leak signal), or heap > 1.6 GiB, GC > 10 %, OOM. Runs 2-3
crossed none of them. Lowering the driver memory is left for the Phase 10 benchmarks.

### D2.6 Fault injection: SIGKILL at the write boundaries, `make smoke-faults` (slice 6)

**What is injected.** A real process kill, not a Python exception: an exception would run
`finally` blocks, `plan.release()` and Spark's own error handling, which a crash does not.
`streaming/faults.py` adds four test-only points to silver's `process_batch`: `after_read`
(plan built, nothing written), `after_late` (late MERGE done), `after_silver` (silver MERGE
done), `after_control` (control row committed, `commits/N` not yet written, so it is also the
"before commits/N" point). At its point, the first batch with late AND on-time rows writes a
marker file (`data/faults/<tag>/<point>.reached`, fsync'd), logs `FAULT REACHED` and holds still.
`e2e/smoke_faults.py` sees the marker and runs `docker kill --signal KILL valkyrie-spark`. The
container's PID 1 is tini, so the kernel kills every process at once: no `finally`, no atexit, no
JVM shutdown hook. If no kill arrives within 120 s, the hook logs `FAULT FALLBACK` and SIGKILLs
the JVM and itself; smoke-faults then reports exit 6 (did not fire as claimed).
*Tradeoff:* the kill lands at a chosen boundary, not at a random instant inside a write. Torn
writes inside a single Delta commit are left to Delta's own atomic commit (not tested here).

**How the hooks stay off (F1, K4).** Active only if `VALKYRIE_FAULTS_ENABLED` is exactly `"1"` AND
a valid point and tag are set. Only `docker-compose.faults.yml` sets them, and only
`e2e/smoke_faults.py` passes that file. It is not named `docker-compose.override.yml`, which
Compose would load by itself. smoke-faults refuses to run if `COMPOSE_FILE` is set. The env is
read once at start-up; when inactive, `hit()` is one comparison of a module global (no env read,
no file I/O, no marker folder; unit test with an env that raises on any read). Active: a loud
WARNING plus a stderr banner at start-up. Tests: `tests/unit/test_faults.py` (18),
`tests/unit/test_compose_faults_isolated.py` (5); `make faults-config-check` prints the number of
`VALKYRIE_FAULT` mentions in the default compose config (must be 0). The full Spark suite (111)
passed with the hooks in place and inert, and created no faults folder.

**Data per silver point** (tiny config, ~12-14 events per run):
A = backfill ending now, caught up, then a graceful stop. While Spark is down: B (start 30 min
ago, so every event is late by >= ~26 min), C (ends now, sent >= 125 + 15 - 60 s after A's end so
that it is on time by >= 15 s), A' (A's seed again: re-stamped duplicates). Spark starts with the
fault file; the first silver batch N holds late = |B| and on time = |C| + |A'|.

**Evidence that it fired (F4), read while the job is down, else exit 6:** the marker (point, batch,
both kinds of rows); exactly one `FAULT REACHED point=X batch=N` line and no `FAULT FALLBACK` in the
killed container's logs; exit code 137 with OOMKilled false; `offsets/N` present and `commits/N`
absent; and the tables in the state the point claims (B in late from batch N or not, C in silver
from batch N or not, 0 or 1 control row for N), read from the Delta log on the laptop with pyarrow
(`e2e/faults_check.py`, a reader independent of Spark).

**Judged after the restart (F3), without the fault file (container env checked: no
`VALKYRIE_FAULT*`):** verify A, B and C (every id in silver ∪ late, none missing, none
twice; B all in late, C and A all in silver; A's kept rows are from its first send; R6a-d not
FAIL; R4/R5 are "not checkable" here, see below); the silver guard's exact (mode, T, C, P),
(resume, N-1, N-1, N) and for `after_control` (resume, N, N-1, N); batch N re-run once; exactly
one control row per batch and its fields, including which attempt wrote it
(`late_inserted_this_attempt`, `inserted_this_attempt`); `watermark_used` = max(m_k, k < N) - W;
row deltas bronze 2|A| + |B| + |C|, silver |A| + |C|, late |B|.

**Results (2026-11-20, VERIFIED; SUMMARY lines in `docs/evidence/phase2/slice6/`):**

| point | batch N | (T, C, P) at restart | control row N written by | late / on-time inserts in it | non-empty orphan files |
|---|---|---|---|---|---|
| after_read | 120 | 119, 119, 120 | the re-run | 12 / 13 | 0 |
| after_late | 122 | 121, 121, 122 | the re-run | 0 / 14 | 0 |
| after_silver | 124 | 123, 123, 124 | the re-run | 0 / 0 | 0 |
| after_control | 126 | 126, 125, 126 | the killed attempt (re-run skipped by txn) | 12 / 13 | 0 |

A first `after_read` run (batch 118) fired, but smoke-faults crashed while reading the down state
(see WHAT_BROKE), so its F4 evidence is incomplete; it is counted as "fired, evidence incomplete",
not as a pass. Its after-the-fact checks (guard, control row, verify A/B/C) agreed.

**inside_bronze (best effort).** Bronze uses the native Delta sink, so it has no hook: smoke-faults
starts Spark normally and SIGKILLs it as soon as bronze's `offsets/N` appears (polled every 10 ms),
then classifies: (i) planned, not in Delta (txn = N-1), (ii) in Delta, not committed (txn = N),
(iii) too late (`commits/N` present). Up to 3 attempts. Result: **(i) on attempt 1** (batch 133,
txn 132, no file written, 0 orphans); after the restart the bronze guard read (T, C, P) =
(132, 132, 133), and the Delta log added exactly 14 rows = the run's 14 events. State (ii) was not
reached, so "in Delta but not in the checkpoint" for bronze is covered only by the D2.2 tests.

**Orphan files (K3).** Data files on disk that no `add` in any Delta commit references. None of
the kills left an orphan with rows. Empty (0-row) orphans exist in late and control from before
slice 6 (23 and 117 at the start). Observed: control gained exactly one per committed control
row (129 rows, 129 empty orphans after slice 6's last run); late gained one in each replay
whose late MERGE inserted nothing (after_late, after_silver, after_control) and none when it
inserted rows. Why Delta leaves these 0-row files is UNVERIFIED. They are counted separately
and never deleted.

**R4/R5 are "not checkable" in fault runs, by design.** Isolation needs no foreign bronze row
within W of the run; A, B and C are sent within ~3 minutes of each other, so each is foreign to the
others. The exact per-run assertions above replace R4/R5 here.

**What we can NOT inject on this laptop (F6):** disk full, a slow or failing disk, network
partitions between Spark and Kafka, losing the single Kafka broker's data (only one broker, no
replication), clock jumps, kills at random instants inside one Parquet or Delta write, and memory
pressure from other tenants. Kafka restarts and topic recreation are not covered in Phase 2.

**Memory:** the same M1 stop lines as smoke-late (D2.5), set before the runs. Container peaks
1.50-1.94 GiB, heap peaks 0.57-0.78 GiB; none crossed. (Corrected in slice 7: this line first
said "heap peak <= 0.66 GiB", but after_silver's heap peak was 0.781 GiB.)

---

## Real-data exploration (between Phase 2 and Phase 3)

### DR.1 Real match data as a fenced, counts-only research step
- **Context:** before the Phase 3 quality gates, check the simulator's event schema against
  real data: 50 ranked matches (summary + timeline) from the public match API of a real 5v5
  MOBA game. Plain Python, 104 calls with a dev key, no pipeline change (empty diff on the
  pipeline paths). Code and findings: `research/real_match_data/`.
- **Where it lives (option B):** one folder with both scripts, tests, the findings and the
  API's legal disclaimer; the main README has one disclaimer line and a link. The wording
  audit becomes: 0 studio names outside that folder and that line. *Rejected:* (A) all
  local, which keeps the audit at 0 but is not reproducible, untested and invisible;
  (C) committed with names hidden in config, which is obfuscation and makes the disclaimer
  impossible. *Tradeoff:* the audit has one documented exception; VALKYRIE's game,
  champions and simulator stay fictional.
- **Seed: the challenger ladder of one platform.** Players are taken in the order returned,
  one page of 20 ranked solo ids each, at most 5, then a snowball. The operator's own
  account had no games in this title (exit 4, by design). 3 ladder players gave 60 ids.
  Every unexpected case stops with its own exit code instead of falling back silently.
  *Tradeoff:* a biased sample (top players, one server, overlapping): 338 distinct players
  in 500 slots, and every match shares a player. The findings describe the schema and data
  quality, not representative gameplay.
- **Counts only:** raw responses stay in gitignored `realdata/`. Committed findings hold
  counts, field paths and an allowlist of schema enums. They are written only if the totals
  reconcile and a privacy check finds none of the 1713 ids and names read from the raw files
  (with a self-test that plants one of each kind). *Why:* the repo is public, and the API's
  docs list "aggregate player stats (no specific players)" as an approved use. *Tradeoff:*
  no examples in the findings.
- **Open: the event id for real data.** 1981 events are byte-identical to an earlier one in
  the same match, and 25.1% of events tie on timestamp, so a content hash or a (type, time,
  actor) key collides. Candidate: match id + frame index + event index. That only works if
  the order is stable across fetches: **UNVERIFIED** (one fetch per match). It is to be
  tested in the real-data backfill adapter (timeline step 7); no more calls now.
- **Design note (UNVERIFIED): post-game data needs a backfill path.** A match arrives only
  after it ends, so by event time every event is late by about the match duration (median
  1652 s here), far beyond W = 60 s (D2.4). Through the realtime path it would all go to the
  late table. Step 7 decides the path.
- **Volume:** real matches have about 20x the simulator's events (median 1220 vs 62 per
  match). This is relevant to the Phase 4 memory headroom: the Spark container already peaks
  at 2.59-2.67 GiB of its 3 GiB limit on runs of about 250 events (D2.5). How memory scales
  with events per batch is UNVERIFIED.

### DR.2 The translator: real matches as our five events (slice R.1, 2026-12-26)
- **Where it lives:** `research/real_matches/`, next to DR.1's folder and under its rule: no studio
  name outside `research/`, except the one line in the README. It imports from the pipeline, and
  nothing in the pipeline imports it.
- **Players are seats 1 to 10, and a match has a code** (HMAC with a secret). A plain hash of a
  match id could be undone by trying all numbers. *Tradeoff:* the same person in two matches cannot
  be seen as one, and that is intended.
- **DR.1's open question, the event id: a fingerprint of the content plus "copy 1, 2, 3".** It does
  not need a stable order, only the same events and the same number of equal ones. The code of the
  match is a part of it. `match_seq` follows time and content, for the same reason. *Rejected:* the
  position in the file. **Settled by slice R.0** (the mentor, 2026-12-26): 5 of 5 matches fetched
  again with another key had the same events, order and copies (14 to 92 each). Only the players' ids
  differ per key, and they are in no event and in no fingerprint.
- **Seat 0 stays "no player".** The rules refuse such events: 107 in 50 matches, 7 kills and 100
  purchases, as the plan said. The translator repairs nothing.
- **Found: a real purchase has no price.** The plan had missed it. Our rules require `gold`, so today
  all 11,599 purchases of the sample would be dead letters. The translator leaves `gold` empty. A
  price list would be a guess: an upgrade costs less than its list price, and some items are free.
  **Settled: DR.3.**
- **The secret for the codes** will lie in a file in `realdata/`, which git ignores (the owner's
  choice, for slice R.2). Today each run takes a new one, because it only counts.
- **A match that is not whole is refused as a whole:** two files that do not belong together, not
  ten players, other seats, no end, another winner. Half a match would give wrong win rates.
- **Checked:** 35 unit tests with invented matches; seven planted faults, each red. One run over the
  50 local files, counts only: 58,540 timeline events, 15,028 messages, nothing unaccounted for.
  Before it prints, the command looks for all real ids and names in its own output.

---

### DR.3 Rules version 4: a purchase without a price is kept (2026-12-26)
- **The owner's choice C:** such a purchase passes with the soft flag S5 `price_unknown`. Before, all 11,599 purchases of the sample would have been dead letters.
- **Missing is not wrong.** A price of 0 or less stays a hard refusal (H10). A price that is no whole number in JSON counts as missing, as in every other field; Avro has none of these.
- **A sum with a missing price in it is NULL,** not the sum of the others: SUM leaves a NULL out, and a part would look like the whole. That holds for a player, for a match and for the gold that no player row can hold. The dashboard shows "not known". A dbt test checks both ways: a match's gold is NULL exactly if a part of it is.
- **Versions 1 to 3 judge as before,** and the live job stays on 3. Verify's own rules know version 4 too.
- *Rejected: a price list.* It would be a guess (DR.2). *Rejected: 0 for a missing price.* Then "spent nothing" and "nobody knows" look the same.
- *Tradeoff:* the columns `gold_spent` and `gold_without_player` of `fct_match` may be NULL now. A database that was built before keeps the old NOT NULL, so it needs one full build before its job goes to version 4. The real matches get a database of their own.
- The simulator plants its faults for versions 1 to 3: a purchase that lost its price is a dead letter there. So the smoke tests with bad data do not run with version 4.

### DR.4 The sender, no flags, and a check that nothing real gets through (slice R.2, 2026-12-26)
- **Everything is apart:** the topic `real-matches`, a lake folder and a database of their own. The sender has the topic's name in its code; the pipeline's own topic cannot be named. No call to the matches' API.
- **All events of the chosen matches are sorted by time,** so nothing should be late. The first five oldest matches go first, then the others (`--skip 5`). *Tradeoff:* what the others did before the newest event of the first five can count as late. It is not lost: it is in the late table, and gold reads it.
- **Each message is sent once.** Sending all 50 a second time adds no row either, but verify cannot judge such a run: a dead letter keeps the place of its first copy, and the second run's manifest names the second one. That test is R.3, with a count. **It ran on 27 December 2026:** bronze grew by 15,028 rows, silver, late and the dead letters by none, and verify still said PASS for both first runs.
- **The manifest is the simulator's own,** so verify needs no change. What the rules will refuse or flag is written there before anything is sent.
- **No player of a real match gets a score or a flag.** The rule looks at the data: a match whose code begins with `rm_` does not count. *Rejected: a switch.* Somebody would forget it, and a flag is a hint about a real person.
- **The privacy check reads every file that the pipeline wrote,** old Parquet files too, the logs, and a dump of the database. It looks for every real match id, player id and name. Then it plants one of each kind and must find it.
- **Six players are called like a number,** for example "777", and our counts hold every short number. So such a name is searched for only where text can stand: text columns and strings in JSON. In a plain line of a log nobody can tell the two apart; the check says how many lines and names that concerns.
- **The secret for the match codes** is a file in `realdata/`, which git ignores. Without it nobody can turn a code back into an id. It is made once; the sender refuses to make a second one.

## Phase 3: quality gates, dead-letter queue, replay, gold

### D3.1 A valid copy after a bad copy: detected in Phase 3, fixed in Phase 4 (planned)
- **Context:** Phase 3 sends rows that fail a hard gate to a dead-letter table (DLQ), and
  the first decision for an `event_id` is final: a later copy of an id that is still open in
  the DLQ is counted (`dup_of_dlq`, `late_dup_of_dlq`) and not inserted. If the first copy
  was corrupt and a later copy is valid, the valid event ends up only in bronze. A replay
  re-checks the DLQ's own corrupt copy, which still fails. **That is silent loss.**
- **Phase 3 (built in slices 1-2): detect and FAIL.**
  - The batch logs a WARNING and its control row keeps both counts.
  - Oracle rule **R14** (verify, its own gate code) FAILs for every open DLQ id that has a
    bronze copy passing every hard rule. It also FAILs if the stream's counts are > 0. It
    says "not checkable", never PASS, when it cannot pin bronze.
  - Tests: the real path (bad copy, then the valid copy in a later batch), a tamper test
    (exactly {R14} fails) and a negative test. Live Phase 3 runs cannot produce the case,
    since there is no duplicate injection before Phase 4 (D1.13).
- **Phase 4 (planned, with duplicate injection): a valid copy resolves the open entry.**
  - In the stream (still the single writer), the accepted copy goes to silver or late,
    classified by its own batch's watermark (R6 unchanged). Then a resolution is appended:
    `resolved_by = 'valid_copy'`, no replay id, the resolving query and batch.
  - Write order per batch: DLQ -> late -> silver -> resolutions -> control -> `commits/N`.
  - Deterministic on a re-run: "every accepted id of batch N that is still open after the
    data writes gets a resolution, insert-if-absent on `dlq_key`". The same final state
    holds whether the crash came before or after the resolution write.
  - Order-independent: valid first (the bad copy is `rejected_dup_of_accepted`), both in one
    batch (a valid copy is preferred), bad first in an earlier batch (resolved by this step).
    Every order ends with the id accepted, which Phase 4's shuffle and duplicate tests
    assert. R14 stays as the detector and must then PASS.
- **Why not in Phase 3:** the fix is only provable with duplicate injection, which D1.13
  places in Phase 4. Building it without a live test would be an unproven claim; detecting
  the gap is provable now.
- **Tradeoff:** until Phase 4, such a case fails verification loudly instead of being
  repaired. It cannot occur with Phase 3's simulator modes.
- **Built in Phase 4 slice 5b (D4.5, 2026-12-21).** As planned above, with one point made
  exact: the step finds its ids from batch N's own stream rows in silver and late (by
  query and batch id, `origin IS NULL`), never from what an attempt inserted, so a re-run
  after a kill between the silver write and the step still writes them. R15 judges it; R14
  stays as the detector and now PASSes. The real-path tests flipped to "accepted and
  resolved"; the R14 tamper test now builds the stranded state by hand and still fails
  exactly R14.

### D3.2 Slice 0: what Spark 4.1.4 and Delta 4.4.1 do, pinned before building (2026-11-26)
Throwaway probes ran in `spark-tools` (`./data` read-only) and wrote only to the container's
`/tmp`. The answers are pinned in `tests/spark/test_phase3_pins.py` (14 tests). No Kafka
writes; the live late and control tables were byte-identical before and after (sha256 of
every file).

| # | Question | Answer (VERIFIED) | Consequence for Phase 3 |
|---|---|---|---|
| P1 | absent vs null field | both parse to NULL; the difference survives only in `raw_value` | "absent = null" (FINDINGS F1) holds by construction |
| P1 | `''` or blank `event_id` | parse to `''` / `'   '` with `parse_ok` true | the C3 gap is real: today they would become silver keys |
| P1 | one field of the wrong JSON type | only that field becomes NULL, the rest is kept; no string -> int coercion (`"7"` -> NULL) | wrong-typed envelope field -> `parse_ok` false -> keyless; wrong-typed per-type field (e.g. `gold: "100"`) -> NULL -> H7. A `wrong_type` fault kind has an exact expected reason |
| P1 | `event_time` without ms, or a number | NULL | H3 |
| P1 | unknown JSON keys | dropped | S4 only sees schema fields set on the wrong type |
| P1 | "not a JSON object" | `from_json` gives a struct of NULLs, not a NULL struct; `json_object_keys(raw_value) IS NULL` exactly for malformed, array, number, `''`, truncated (false for `{}`) | H1 uses `json_object_keys` |
| P2 | ALTER ADD `array`/`map` on an append-only table | works; old rows NULL; writers without the columns still work; still append-only | `quality_flags`, `reject_counts`, `flag_counts` can be added in place |
| P2 | insert-only MERGE that inserts nothing | no commit | supports the recorded cut (plan addendum B); slice 1 tests it on the DLQ code |
| P3 | P vs C after `query.stop()` | idle: P == C. During a batch: `stop()` waits for the running `foreachBatch` function, then does not write `commits/N`, so P == C + 1 | the rules-version guard is needed; replay's "P == C" check can refuse after an ordinary `make spark-stop` |
| P4 | batch overwrite with `txnAppId`/`txnVersion` already present | skipped: no new version, old rows kept | gold's crash re-run works as planned; no fallback needed |
| P5 | `VACUUM ... RETAIN 168 HOURS DRY RUN` | lists only unreferenced files older than the retention; a referenced file is kept whatever its mtime; a dry run writes nothing | the dry run can be compared with our own orphan list |
| P5 | what VACUUM writes | two commitInfo-only commits, `VACUUM START` and `VACUUM END` (no txn) | `delta_log.reconcile` is unaffected; smoke-restart's "every commit in (V0, V1] has one txn" check would fail if VACUUM ran mid-run, so VACUUM runs only with the stream stopped |
| P5 | retention below the default | refused (`DELTA_VACUUM_RETENTION_PERIOD_TOO_SHORT`) | the safety check stays on; it is never disabled |
| P5 | time travel after VACUUM | every version still reads, count == the log's count | on append-only tables VACUUM removes only never-committed files |
| P5 | VACUUM speed | file listing uses `spark.sql.sources.parallelPartitionDiscovery.parallelism` (10,000 tasks by default): 371 s on a 6-file table on `local[1]`, 25 s at 2 | `make vacuum` and the tests set it low |
| P6 | dry run on copies of live late (v33) and control (v132) | 26 and 131 orphans, none older than 7 days on 2026-11-26 07:45 UTC, so the dry run listed 0, matching our list; a real VACUUM on the copies kept every version readable (34 and 133 checked) | the first live orphans become eligible on 2026-11-26 09:25 (control) and 2026-11-27 13:53 (late) |
| P7 | where the 0-row orphans come from (D2.6 left it UNVERIFIED) | reproduced on toy tables: an append of 1 row split over 2 partitions writes one empty file that the commit does not list (`coalesce(1)`: none); an insert-only MERGE that inserts nothing writes one empty file and no commit | matches the D2.6 pattern (one per control row; late in no-op re-runs). That each live file came from exactly these paths is UNVERIFIED. `coalesce(1)` in `write_control_row` is a one-line fix, measured in slice 6; no-op MERGEs still need VACUUM |

**Corrections to the plan from P1:**
- A row's key kind follows `key_ok`, not its rule number. A row with an absent or wrong-typed
  envelope field (`event_type`, `schema_version`, `match_id`, `match_seq`) has `parse_ok`
  false, so it is keyless (keyed by offset) although its reason is H7.
- Each rule fires only on its own condition: H5 on a non-null unknown type (a NULL type is
  H7), and H1 on `json_object_keys(raw_value) IS NULL`.

### D3.3 The memory growth line is judged after 3 warm-up runs (slice 1 baseline, 2026-11-26)
- **What happened:** the baseline for slice 1 (unchanged Phase 2 code, `make smoke` × 5 back
  to back after a Spark start, `bench/smoke_measure.py`) crossed the growth line of D2.5,
  "container peak grows > 0.1 GiB from one run to the next without a Spark restart", on
  runs 1 -> 2 and 2 -> 3. Per the plan that was a STOP.
- **Decision rule, fixed before runs 4-5:** warm-up if both growths 3 -> 4 and 4 -> 5 are
  < 0.1 GiB of container peak and the heap peak does not rise by > 0.1 GiB either;
  otherwise a leak signal in the Phase 2 code (stop, no slice 1 code).
- **Numbers (VERIFIED, `docs/plans/s1/baseline.jsonl`):**

  | Run | Container peak | Growth | Heap peak | Heap growth |
  |---|---|---|---|---|
  | 1 (starts Spark) | 1.483 GiB | | 0.496 GiB | |
  | 2 | 1.698 GiB | +0.215 | 0.568 GiB | +0.072 |
  | 3 | 1.817 GiB | +0.119 | 0.652 GiB | +0.084 |
  | 4 | 1.835 GiB | **+0.018** | 0.667 GiB | +0.015 |
  | 5 | 1.839 GiB | **+0.004** | 0.667 GiB | +0.000 |

- **Result: warm-up.** The JVM takes more memory in its first runs after a start and then
  levels off. Not a leak.
- **The line from now on:** "container peak grows > 0.1 GiB between consecutive runs
  **after 3 warm-up runs since a Spark start**". The absolute lines (peak > 2.8 GiB,
  heap > 1.6 GiB, GC > 10 %, OOM) apply to every run, warm-up included. The "after"
  measurements of each slice use the same sequence (Spark stopped, then the same runs back
  to back), so like is compared with like.

### D3.4 Slice 1: gates and the dead-letter queue in the stream (2026-11-26)
Built as planned (plan sections 1-2, addenda A and B). The choices made while building:
- **Key (C3):** `key_ok` also needs a non-blank `event_id` (after trim). A blank id is
  keyless, so it goes to the DLQ by offset (H2). Verify's two key mirrors changed with it.
  Live bronze had 0 blank ids before the change (read-only count, bronze version 140), so
  no live row moves.
- **Where the gates run:** `plan_batch` adds the gate columns before dedupe, so dedupe can
  prefer a copy that passes every hard rule, then the lowest offset (D2.3 unchanged for
  all-valid batches). `m_k` still counts every keyed row, rejected ones included (plan 1.5).
- **Write order:** DLQ -> late -> silver -> cut -> control row -> `commits/N`. New fault
  point `after_dlq` (same firing condition as the other four: late and on-time rows; slice 5
  decides whether its live run also needs DLQ rows).
- **The DLQ write:** keyless rows by `off:<topic>/<partition>/<offset>`, rejected keyed
  rows by `id:<event_id>`. A rejected copy of an id already in silver (+-H) or late is
  `rejected_dup_of_accepted` and not written. The rows are anti-joined with the DLQ first,
  and the insert-if-absent MERGE must insert exactly that many (`DlqWriteError`
  otherwise: a second writer or a bug). Nothing to reject: no read, no commit.
- **D_open** (keyed DLQ rows without a resolution) is read once per batch, after the DLQ
  write. It then also holds this batch's own rejected ids, which are never among its
  accepted ids (one copy per id), so every attempt of a batch sees the same set.
  An accepted copy whose id is in D_open is counted (`dup_of_dlq`, `late_dup_of_dlq`),
  not inserted, and logged as WARNING `valid copy stranded in DLQ` (D3.1).
- **Explicit column lists in the silver and late MERGEs** instead of `INSERT *`: an
  upgraded table has `quality_flags` at the end, a new one has it elsewhere, and a named
  list does not depend on column order.
- **Defaults for the new paths are sibling folders** of the late and control tables
  (`dead_letter`, `dlq_resolutions`, `replays`). A config that sets only the Phase 2 paths
  (tests, tools) therefore can never touch the live lake.
- **Control row:** the plan's `dlq_inserted` / `dlq_already_present` are split into keyless
  and keyed terms, so both DLQ equations of plan 2.5 can be checked (R8). Plus the cut
  (`silver_version`, `late_version`, `dlq_version`, `resolutions_version`, read from the
  Delta logs after the writes, no Spark job) and `cut_ms`, with each read's ms in the
  `silver batch` log line.
- **Rules-version guard (not overridable):** while batch P is in flight, the version
  recorded for P (its control row, else its DLQ rows) must match. Without such a record,
  batch P - 1's version must match. The first attempt's version is then unknown, and
  finishing P with P - 1's version is the one choice that cannot differ from it once a
  writer has run. A Phase 2 batch (no version) may be followed by any version.
- **A missing DLQ or resolutions table after a Phase 3 batch** is refused (overridable with
  `SILVER_ALLOW_REBUILD`, like the late table, D2.4).
- **The replays table** is created now with a fixed schema; slice 3 writes it.
- **Verify:** R8 (the equations, per Phase 3 control row) and R9 (at batch C's recorded
  cut: S, L and D_open disjoint, no `dlq_key` twice, no keyed id twice, resolved ids in S
  or L). Every smoke FAILs if the run has a DLQ row (R10, D3.5).
- **The balances of plan 2.8 stay in verify's consistency section,** not in R9. That
  section already owned D2.3's balance; it now reads "silver + late + D_open keyed ==
  distinct keyed bronze ids", plus "DLQ keyless rows == sum keyless_rows of Phase 3
  batches". Repeating them under R9 would make one fault fail two rules, and the tamper
  tests assert exact sets of failing rules.
- **Writes after the cut** are reported per table (`versions_after_cut`), not judged. R9
  reads at the cut, so it cannot see them; R1-R3 read the newest versions and still do.
  Turning it into a FAIL (a cheap second-writer detector) is an open question for the user.

### D3.5 R10 "good data is never dead-lettered"; one JVM per Spark test file (2026-11-27)
- **R10 replaces the unnamed "DLQ rows of this run" check** (manifests v1-v3 are good
  data). The old check failed with a note that named no rule, picked keyless rows by the
  run's offset range even where other producers wrote inside it, and gave no verdict.
  - **R10a:** a DLQ row (any key kind, resolved or not) whose `event_id` is one of the
    manifest's ids FAILs. Not checkable when the manifest lists no ids.
  - **R10b:** a DLQ row not caught by R10a at offsets only this run wrote FAILs. A
    partition's `[min, max]` is the run's own range when `count == max - min + 1`. Rows in
    ranges that other producers shared cannot be attributed: they are counted (`shared_rows`,
    `shared_keyless`) and the verdict is "not checkable", never PASS. Without
    `kafka_offsets` (manifest v1): not checkable.
  - What changed in strength: a good event pushed to the DLQ still FAILs, by id or at the
    run's own offsets (tamper tests in `test_dlq_verify.py` and `test_verify_oracle.py`). The one
    case that no longer FAILs is a row in an offset range other producers shared: it was
    a FAIL that could blame the run for another producer's message, and it is now
    "not checkable" with its count shown. `dlq_rows_for_run` (by id + own + shared)
    stays in the report; every smoke must show 0.
  - Every DLQ failure note now starts with its rule name (R9 or R10), as the tamper tests
    require.
- **`make test-spark` runs one pytest process per test file** (`SPARK_TESTS=path` still
  runs one process). It is a workaround for the test-JVM retention in WHAT_BROKE (holder
  not found). Tradeoff: one JVM start per file instead of one in total, against a full
  suite that no longer depends on how many tables earlier files opened. The test
  session's Spark settings, the job and verify are unchanged.
- **Memory stop line for TEST containers** (set 2026-11-27, before the measuring rerun;
  **replaced after measurement** by the gate at the end of D3.5). STOP when anonymous memory (`memory.stat` `anon`) is > 2.5 GiB, or
  on any test failure, OOM kill or non-zero exit. File cache (`file`) does not count.
  - Why not the job's line: D2.5's line (container peak > 2.8 GiB) was set for the
    streaming job. Applied to test containers it tripped on four files, but
    `test_silver.py` peaked at 2.978 GiB with at most 444 MB of live heap and 1,417 MB
    committed. Most of that peak can be file cache from the Delta tables the tests write
    into the container's `/tmp`, and the kernel reclaims file cache before it OOM-kills.
    Anonymous memory (heap, JVM native memory, Python) is what cannot be reclaimed.
    2.5 GiB leaves 0.5 GiB of the 3 GiB limit for the cache and the kernel.
  - Applied to `test_dlq.py` and `test_silver.py` (the files with the highest peaks):
    if both stay under it, no file is split. If either goes over, that file is split by
    theme, and a split file still over the line is a STOP.
  - The streaming job's line (container peak > 2.8 GiB, D2.5) is unchanged. The "after"
    runs also report the job's anon/file breakdown, as information for Phase 4, not as a
    new line.
  - **Measured, and the premise was wrong** (the same day). The file cache was small:
    0.21-0.26 GiB at most, and 25-48 MB at the moment of the anon peak. The peaks were
    anonymous memory: 2.950 GiB (`test_dlq.py`) and 2.927 GiB (`test_silver.py`), almost
    all of it the `java` process; Python held about 50 MB. Both files were split as
    planned (`test_dlq.py` / `test_dlq_recovery.py` / `test_dlq_verify.py`,
    `test_silver.py` / `test_silver_stream.py`, shared builders in `dlq_helpers.py` and
    `silver_helpers.py`). Every split file still had 2.2-2.9 GiB of anon, the 2-test file
    included. **So 2.5 GiB of anon is too tight for a JVM allowed `-Xmx2g`:** the heap may
    grow to 2 GiB and JVM native memory comes on top, however few tests a file has. The
    line was set before the facts were known, and it was the line that was wrong, not the
    tests.
- **Why the JVM is bigger than its heap** (measured on `test_dlq_recovery.py` at `-Xmx2g`,
  JVM memory MXBeans sampled every 3 s next to the container's anon memory). At the anon
  peak (3,003 MB) the java process held 2,899 MB:
  - 2,048 MB of committed heap: during a test the heap grows to the full `-Xmx`, and the
    forced GC at teardown shrinks it again, so per-test numbers under-read it;
  - 366 MB of non-heap (metaspace, code cache) and 0 MB of direct buffers;
  - 485 MB that no JVM counter covers (median 550 MB over the run; up to 576 threads).
- **A smaller test heap was tried and not kept.** With `-Xmx1536m` for tests only, all 147
  tests passed with 0 OOM kills, but three files stayed over 2.5 GiB of anon:
  `test_dlq_recovery.py` 2.525 GiB, `test_verify_oracle.py` 2.649 GiB, and
  `test_late_routing.py` 2.975 GiB. That last peak is two JVMs: one test starts the real
  pipeline, a 512m JVM, as a subprocess. All three filled the whole 1,536 MB heap. A heap
  small enough to pass the line (about 1.25 GB) would be below what they use, so it was
  reverted.
- **Decision (2026-11-27): test containers get `mem_limit` 4 GiB, and the test JVM keeps
  `-Xmx2g`, the same as the job.** This changes the earlier "no limit changes", for the
  test harness only. It failed the 3.5 GiB anon rule below and was reverted at first. It
  was then restored, after measurement, together with the new gate (end of D3.5), as the
  exact Makefile version measured in the m4g run. No new full-suite run was made for it:
  m4g is the evidence for this configuration.
  - The job (`spark`, 3 GiB, `SPARK_DRIVER_MEMORY` 2g) and verify (`spark-tools`, 1.5 GiB)
    are unchanged.
  - How: `make test-spark` sets `SPARK_MEM_LIMIT=4g` (`SPARK_TEST_MEM_LIMIT`) on its own
    `docker compose run` only.
  - Why: tests run with the same heap as the job, so they cover what the job does, and
    the anon measured (heap + about 0.85-1.1 GB native) fits under 4 GiB with room. A test
    heap below the job's would make test failures say little about the job.
  - Cost: the laptop budget. Kafka 1 + job 3 + tests 4 = 8 GiB is over the 6.5 GiB line,
    so `make test-spark` refuses with exit 2 while the job container (`valkyrie-spark`)
    runs.
- **Test-container rule, set before the 4 GiB run (replaced the 2.5 GiB anon line; itself
  replaced after measurement by the gate below): KEEP only if** all tests pass, there are 0 OOM kills, there is 0 swap use (`memory.swap.current`,
  `memory.swap.peak` and `memory.swap.events` sampled), and every file's anon peak is at
  most 3.5 GiB. Otherwise revert and STOP.
  - Swap in the earlier 3 GiB runs: **unknown per run**. Docker lets a container swap as
    much as its memory limit by default, WSL has 4 GiB of swap, and those samplers did not
    record swap. The WSL VM did swap since its boot at 09:05, which was before all of
    those runs: `/proc/vmstat` shows `pswpout` 436,925 pages, about 1.67 GiB written out.
    That counter is VM-wide, so it cannot say which run swapped. It is possible that
    "0 OOM kills" at 3 GiB relied on swap.
- **Result of the 4 GiB run (m4g): failed the 3.5 GiB anon rule; reverted, then restored
  under the new gate below.**
  - Passed: all 147 tests passed, every file exited 0 and there were 0 OOM kills.
  - Swap: 0 in every container (`swap.current`, `swap.peak` and all swap events stayed 0).
    The VM-wide `pswpout` did not move during the run (436,925 before and after).
  - Every container had the 4 GiB limit (4,294,967,296 bytes). The suite took 4,494 s
    (74 min 54 s).
  - **The anon line failed in one file.** `test_late_routing.py` reached **3.681 GiB**,
    with 14 samples over 3.5 GiB.
    - All 14 fall in the two minutes (18:28:57-18:30:54 UTC) when
      `test_upgrade_from_slice3_then_each_new_guard_refuses_with_exit_2` runs the real
      pipeline as a second JVM.
    - At the peak, the test JVM's RSS was 3.04 GB (heap committed 2,048 MB, non-heap
      390 MB, about 600 MB uncounted) and the child JVM's was 0.67 GB.
    - With one JVM, this file's highest anon was 3.143 GiB.
  - Highest anon in the other files:
    - `test_verify_oracle.py` 3.144 GiB (java RSS 3.13 GB: heap 2,048, non-heap 371,
      about 700 MB uncounted, 554 threads);
    - `test_dlq_recovery.py` 2.888 GiB;
    - all others 0.57-2.49 GiB.
    - File cache was at most 0.26 GiB in every file.
  - **Observed, cause UNVERIFIED:** with 1 GiB more room, the same test JVM grew bigger.
    Under the 3 GiB limit, `test_verify_oracle.py` never went above 3.000 GiB of container
    usage (part 4, `docker stats`; anon itself was not sampled then). Here it reached
    3.144 GiB of anon, and the test JVM alone in `test_late_routing.py` reached
    3.143 GiB. So the native part outside the heap seems to grow into the room it is
    given. A higher container limit therefore does not set a fixed peak.
- **We stop iterating on test-container memory lines (2026-11-27).** The 2.5 GiB and
  3.5 GiB anon lines were limit-minus-margin guesses. The m4g run shows that JVM non-heap
  grows into the room it is given, so a fixed margin is not a sound test gate.
- **Test-container gate (replaces both anon lines, set after measurement for the reason
  above):** all tests pass, every file exits 0, 0 OOM kills and 0 swap, all per file.
  - Every slice report gives the anon peak per file, compared with the m4g baseline
    (table below).
  - A file whose anon peak is within 0.2 GiB of the container limit (at or above 3.8 GiB
    with 4 GiB) is **flagged** for the next slice's plan. That is not a STOP.
  - The job's lines (D2.5 container peak, D3.3 growth line) are unchanged.
  - m4g baseline, anon peak per file (GiB; 4 GiB limit, `-Xmx2g`, 0 swap, 0 OOM kills):

    | File | anon peak | File | anon peak |
    |---|---|---|---|
    | test_bronze_table.py | 1.741 | test_phase3_pins.py | 1.591 |
    | test_delta_compat.py | 1.134 | test_raw_parse.py | 0.571 |
    | test_dlq.py | 2.093 | test_silver.py | 2.082 |
    | test_dlq_recovery.py | 2.888 | test_silver_stream.py | 2.490 |
    | test_dlq_verify.py | 2.461 | test_verify_manifest.py | 2.163 |
    | test_jars_lock_image.py | (too short) | test_verify_oracle.py | 3.144 |
    | test_late_routing.py | 3.681 (two JVMs) | | |

  - No file is flagged at this baseline. The highest, `test_late_routing.py`, is
    0.32 GiB under the 4 GiB limit.
  - The uncounted native memory and the thread counts are a Phase 4 item (WHAT_BROKE).

### D3.6 The job's memory step is sizing, not a leak; job heap 2g -> 1536m (2026-11-28)
- **What happened:** in slice 1's after sequence the job crossed two of its lines (D2.5,
  D3.3):
  - growth from smoke 4 to smoke 5: +0.436 GiB container, +0.400 GiB heap peak;
  - smoke-late: container peak 2.951 GiB, and `memory.current` reached the 3 GiB limit.
- **Leak or sizing? Measured on the running job** (jcmd's module,
  `java -m jdk.jcmd/sun.tools.jcmd.JCmd`; the `jcmd` launcher is not in the image). At each
  point: `GC.heap_info`, a full GC (`GC.run`), `GC.heap_info` again.

  | Point | Heap committed | Heap used | Live after full GC |
  |---|---|---|---|
  | start (job idle 7.5 h) | 570.0 MiB | 409.8 MiB | 167.0 MiB |
  | after smoke 1 | 874.0 MiB | 504.2 MiB | 197.9 MiB |
  | after smoke 2 | 884.0 MiB | 393.9 MiB | 198.7 MiB |

  - The live heap grew +30.9 MiB and then +0.8 MiB per smoke. That is under the ~50 MB
    leak line fixed before the measurement, so **not a leak**.
  - What grows is the heap that G1 commits: 570 to 880 MiB with about 200 MiB live.
- **Why it fills the container (arithmetic on measured parts):** after the full GC the
  container held:
  - heap committed: 657 MiB;
  - metaspace: 242 MiB;
  - Python: about 76 MiB;
  - other JVM native memory: about 690 MiB.

  With G1 at its full 2 GiB, that is about 2.98 GiB, the 3 GiB limit. So `-Xmx2g` can
  fill a 3 GiB container with no leak at all, and the peak and growth lines then fire.
- **Decision:** the job's heap default `SPARK_DRIVER_MEMORY` 2g -> **1536m** (compose
  default only; plan section 6, lever 3).
  - Estimated peak: 1.5 + 0.24 + 0.69 + 0.08, about 2.5 GiB, under the 2.8 GiB line.
  - The container limit stays at 3 GiB, so the laptop budget is unchanged
    (Kafka 1 + job 3 + batch 2 = 6 GiB of limits).
  - The Python fallback of "2g" in `streaming/pipeline.py` and `bronze.py` applies only
    when the variable is unset. Compose always sets it.
- **Known mismatch:** test JVMs keep `-Xmx2g`. `make test-spark` and `make test-spark-fast`
  pass `SPARK_DRIVER_MEMORY=2g` (`SPARK_TEST_DRIVER_MEMORY`). So the tests run with more
  heap than the job, and a test can pass with heap use the job would not survive. Every
  after sequence measures the job's own heap.
- **Rule for the one after sequence, fixed before it:** Spark restarted, then 3 warm-up
  smokes, smokes 4-7, then smoke-late. PASS needs all of:
  - median silver addBatch ≤ 14,832 ms, over smokes 4-7, the runs after the warm-up
    (runs 2-7 are reported next to it; smoke 1 starts Spark and is excluded, as in D3.3);
  - container peak ≤ 2.8 GiB in every run;
  - growth ≤ 0.1 GiB between consecutive smokes after the warm-up;
  - every R check PASS;
  - 0 missing and 0 duplicate ids;
  - 0 OOM kills and 0 swap.

  FAIL means no more tuning: report, a WHAT_BROKE known limit, a commit only if
  correctness passed, STOP.
- **Result of that sequence (2026-11-28, `-Xmx1536m` VERIFIED from the job's command
  line): FAIL on speed, PASS on everything else.**
  - **Speed: FAIL.** Median silver addBatch over smokes 4-7 = median(16,809, 13,552,
    16,702, 19,560) = **16,755.5 ms > 14,832 ms**. Runs 2-7 give the same median.
  - **Memory: PASS.**
    - Container peaks were 1.510-1.986 GiB in the smokes and **2.458 GiB in smoke-late**
      (≤ 2.8; it was 2.951 at 2g).
    - Growth after the warm-up: +0.063, +0.006, +0.069 and +0.073 GiB (each ≤ 0.1). The
      heap peak stayed flat at 0.744 GiB from smoke 3.
    - 0 swap, 0 OOM kills, GC 0.27-0.58 %.
  - **Correctness: PASS.** All 8 runs PASS: 351 events, 0 missing, 0 duplicates, all R
    checks PASS, 0 DLQ rows.
  - By the rule: no more tuning. Known limit in WHAT_BROKE. The heap change is committed,
    because correctness passed.

### D3.7 Slice 2: bad-data mode, manifest v4, R10c/R10d/R11/R14 (2026-11-28)
Plan `docs/plans/phase3-slice2-plan.md`, approved with these decisions:
- **Q1 A:** R11 and R14 use verify's own gate code, `streaming/oracle_gates.py`. It is
  standard-library Python that re-parses `raw_value`. It imports nothing from the job
  (`gates.py`, `silver.py`, `schemas.py`), so a bug in the job's parser or rules shows up
  as an R11 FAIL.
- **Q2:** piece 3 of the smoke-bad evidence (control `reject_counts` / `flag_counts`) is
  "not checkable" (exit 2), never PASS, when other producers' rows share the run's batches.
- **Q3:** `wrong_type` is one kind with two variants: `envelope` (`match_seq: "abc"`,
  keyless) and `field` (`gold: "100"`, keyed). The coverage search needs both.
- **Q4:** `new_region` corrupts exactly one whole match per run (the smallest
  `sha256(f"{seed}:region:{match_id}")`).
- **Q5:** the live runs are 3 × `make smoke-bad` and then 1 × `make smoke` (about 735 events).
- **Q6:** the tamper sets derived in plan section 4 are the expectation. Any difference is
  reported, never bent to fit.

**Three conditions added at approval (fixed before any code):**
1. **The watermark must ignore bad rows.** A Spark test feeds the same batches twice:
   once with good rows only, once with the good rows plus DLQ'd (`epoch_time`) and
   flagged (`future_time`) rows. `m_k` (`batch_max_clamped_event_time`) and the watermark
   must be equal in both. If the test fails, that is stream code: STOP and report. No
   stream change in this slice.
2. **No verdict on the heap line.** The heap line (≤ 1.6 GiB) cannot fire while the job
   runs with `-Xmx1536m` (D3.6), so the heap peak is reported with no verdict.
3. **Growth is compared within one target only.** Report the container-peak growth for
   smoke-bad runs 1 → 2 → 3, with no verdict. Run 4 is a different target (`make smoke`),
   so 3 → 4 cannot be judged. This replaces plan section 9.3's "growth for run 3 → 4".

**Condition 1 failed, then decided (2026-11-28): m_k skips rows past the S1 tolerance.**
- **What failed:** the condition 1 test, in backfill. A `future_time` row (+24 h) is keyed,
  so it counted in m_k, clamped to its Kafka time. In backfill that is the send time,
  after every event of the run. m_k moved by up to 2 min and the wm by 2 min (slice 2
  report, section 1). Realtime passed only because of its data.
- **Decision (project owner, option 1 narrowed):** a keyed row with
  `event_time > ingest_time + 5 min` (the S1 condition, D1.13) **never counts in m_k,
  whatever its class**: accepted, flagged or rejected. Every other D2.4/D3.4 m_k rule
  stays: keyed rows only, rejected keyed rows still count, NULL Kafka time never counts,
  and the clamp to the Kafka time stays.
- **Why it is safe:**
  - D3.4 counted rejected rows only to keep D2.4/D2.5 unchanged ("the clamp bounds the
    effect of a bad row", plan 1.5). In backfill the clamp does not bound it.
  - D2.4's "same wm on replay" holds: the condition reads only stored bronze columns
    (`event_time`, `ingest_time`) and a constant (`FUTURE_TOLERANCE_S` = 300). It does
    not depend on the rules version.
  - Live bronze had 0 such rows (read-only count, 9,549 keyed rows). Recorded control
    rows and live routing do not change.
- **Where:**
  - the job: `streaming/silver.py` `beyond_future_tolerance` and `clamped_event_time`;
  - verify, written again: `_clamped_us`, used by R6d and the isolation gate. R6d reads
    `bronze_ingest_time` from silver/late.
- **Tests:**
  - condition 1, now also "the same good rows are routed to late";
  - a boundary test: +5 min counts, +5 min 1 ms never, for accepted, flagged and
    rejected rows;
  - a pin: the exclusion equals the S1 flag on every three-way case;
  - an isolation case in `test_verify_oracle.py`.

**Results (2026-11-28; VERIFIED from `docs/plans/s2/*.out`, the job's log and cgroup files).**
- **Spark tests (D3.5 gate, one file per container, 4 GiB):** the 9 touched files pass, each
  exit 0, 0 OOM kills, 0 swap. Anon peaks (GiB, m4g baseline in brackets): test_dlq_oracle
  3.111 (new), test_dlq 2.227 (2.093), test_dlq_recovery 2.981 (2.888), test_dlq_verify
  2.213 (2.461), test_late_routing 3.686 (3.681), test_silver 2.136 (2.082),
  test_silver_stream 2.773 (2.490), test_verify_manifest 1.953 (2.163), test_verify_oracle
  3.033 (3.144). None at the 3.8 GiB flag. Totals: 168 Spark tests, 763 unit tests.
- **Live runs** (Spark started by run 1 with the new image; one `bench.smoke_measure` each):

  | run | exit | events (bad) | DLQ / flagged | container peak | heap peak | GC | spark-tools peak |
  |---|---|---|---|---|---|---|---|
  | smoke-bad 1 | 0 | 243 (82) | 73 / 9 | 1.628 GiB | 0.499 | 0.36 % | not sampled |
  | smoke-bad 2 | 0 | 243 (73) | 60 / 13 | 1.758 | 0.502 | 0.29 % | **1.500 (limit), swap 63 MB** |
  | smoke-bad 3 | 0 | 247 (83) | 72 / 11 | 1.995 | 0.687 | 0.29 % | 1.420, swap 0 |
  | smoke 4 | 0 | 14 (0) | 0 / 0 | 2.001 | 0.703 | 0.28 % | 1.397, swap 0 |

  - Every smoke-bad run: verify PASS, R6a-d and R8-R11, R14 PASS, all 14 gates exact in
    the evidence table (manifest = tables = control = recompute = not elsewhere, 0 extra),
    no shared batches. R4/R5 "not checkable" on bad-data runs, as designed.
  - smoke 4: the run's DLQ rows = 0; R4, R5, R6a-d, R8-R11, R14 PASS; isolated (margin
    254,901 ms).
  - Job lines: container peak ≤ 2.8 GiB, GC ≤ 10 %, 0 OOM kills, 0 swap (job cgroup
    `memory.swap.peak` 0 over all 4 runs; 0 restarts). Heap: reported, no verdict (cond. 2).
  - Growth, smoke-bad 1 → 2 → 3 (cond. 3, no verdict): peak 1.628 → 1.758 → 1.995 GiB,
    end of run 1.461 → 1.593 → 1.832 GiB. Run 4 is not judged against run 3.
  - `spark-tools` (verify): 0 OOM kills in the 3 sampled runs (the plan's only line), but
    in run 2 its cgroup hit the 1.5 GiB limit (`memory.peak` 1.500 GiB, anon 1.481) and
    swapped 63 MB. Run 1 was not sampled (it finished with a full report, so it was not
    killed). Reported, not tuned.
  - Reported only: silver addBatch 25,504 / 26,889 ms (smoke-bad 2, 3; run 1's only batch
    was the first after start, 26,059 ms) and 11,378 ms (smoke 4). `dlq_ms`, the first live
    DLQ writes: 9,807 / 9,638 / 9,807 ms per bad batch, 0 in smoke 4. `wm_read_ms`:
    1,089 / 2,409 / 1,968 / 1,362 (all under D2.4's 3 s line).
- **Noted, not changed:** the control row's `clamped_rows` still counts a keyed row with
  Kafka time < event_time even when the row is past the S1 tolerance and so not in m_k. It
  is a report counter only (no rule reads it).

### D3.8 Slice 3: replay of DLQ rows under a newer rules version, the lease, R12 (2026-11-28)
Plan `docs/plans/phase3-slice3-plan.md`, approved with these decisions:
- **Q1 A:** verify's `spark-tools` default limit goes 1536m → 2g (`SPARK_TOOLS_MEM_LIMIT`);
  its heap stays 1g. Slice 2 verify reached its 1.5 GiB limit once (D3.7 results).
- **Q2 A:** the stream stays on rules v1 after a replay, so `new_region` stays predictable
  (corrupt.py: DLQ `bad_enum` under v1) and smoke-bad stays judgeable.
- **Q3 A:** replay needs P == C == T. If a stop left a batch in flight (P == C + 1, D3.2
  P3), the laptop wrapper first lets the job finish it (start, wait for `commits/P` and
  idle, graceful stop), at most twice, then refuses. This happens before the lease exists.
- **Q4 A:** the selection is lake-wide: every D_open row with the given reasons and an
  older rules version. smoke-replay run 1 therefore also replays slice 2's open SEA rows.
- **Q5:** the live runs, approved as one batch: 3 × `make smoke-replay` + 5 × `make smoke`
  (about 805 events), including 3 lease probes.
- **Q6:** the wrapper removes its own lease after a completed replay. `make replay-unlock`
  exists, but is never run without asking the project owner.

**Memory lines, changed at approval (plan 2.4 replaced).** The rule behind the change: no
"limit minus a margin" lines for the batch containers. JVM non-heap memory grows into the
room it is given, so a peak near the limit is not by itself a fault.
- `spark-tools` and `spark-batch`: **STOP only on an OOM kill.** Peak, anon, heap and swap
  are reported only.
- The laptop sum: reported only. The limits of the containers that can run at once add up
  to at most 6.25 GiB (Kafka 1 + job 3 + spark-tools 2 + simulator 0.25).
- The job's lines stay as written, and each one is a STOP: container peak ≤ 2.8 GiB,
  GC ≤ 10 %, 0 OOM kills, 0 swap, and the growth line on same-target runs (Part B,
  5 × smoke: growth 3 → 4 and 4 → 5 ≤ 0.1 GiB, D3.3). The heap peak is reported (it
  cannot reach 1.6 GiB with `-Xmx1536m`, D3.7 condition 2).

**Build rule:** build in plan order, the pins first. If a pin in step 1 contradicts the
plan: STOP and report.

**Amendment (2026-12-04): R12 scope, option b.** smoke-replay run 3's last verify hit the
600 s timeout. A measured re-run took 316 s and PASSed with 2.7 % GC, so the cause was not
verify's memory (WHAT_BROKE). Decision: R12's time-travel parts run only where they add
something new.
- R12a, c, d, e, f, i run lake-wide in every verify. R12d now reads each resolved entry's
  DLQ row as it is now (the DLQ is append-only); R12i takes every replay's cut from its
  audit row.
- R12b, g, h run for the replays in scope. Default: newer than the last verified replay
  in `data/status/r12_verified.json`. `--replay-id X`: only X. `--all-replays`: every
  replay. No usable state file: every replay. Library calls (the Spark tests): every replay.
- The state file is written by the e2e host (`orchestrator.verify_report`) only after R12
  PASSes in the default or all scope, atomically. Verify stays read-only. `make verify`
  by hand records nothing (conservative).
- Trade-off, accepted and tested: a tamper only R12b/g can see, made after a replay was
  verified, is found by `--all-replays` only. The smoke SUMMARY records the scope of
  every run (mode, in_scope, skipped).

**Growth STOP decision (2026-12-04).** Part B smoke 3 → 4 grew +0.246 GiB (heap flat,
native memory). Rule fixed before more runs: 5 more smokes on the same job; cgroup peak
growth from smoke 5 to smoke 10 ≤ 0.1 GiB is a plateau (a WHAT_BROKE known limit, Native
Memory Tracking in Phase 4); more is STOP. Result: +0.054 GiB, plateau.

**Results (2026-11-28 to 2026-12-04).**
- Spark test files, one container each (D3.5): all pass. Peaks 1.5-3.78 GiB, none at the
  3.8 GiB flag, 0 OOM, 0 swap. After option b, the 6 files that use verify: all pass,
  108 tests.
- Open SEA rows left by slice 2 (read-only count): 92, all `bad_enum`, in 3 matches.
- smoke-replay (Part A), on all 3 runs:
  - the lease probe refused the job (exit 2, no query start, C/P/T unchanged);
  - the replays resolved 121, 38 and 31 rows, every SEA event of each run, nothing else;
  - R12 PASSed after each replay;
  - "same id again" changed no version in the 6 tables.
- Part A outcome: runs 1 and 2 PASS. Run 3 was NOT CHECKABLE (the timeout above). Its
  missing check was done in the measured re-run: R12 PASS.
- smoke-replay memory: job peak ≤ 1.74 GiB, spark-batch ≤ 1.64 GiB (replay JVM heap
  ≤ 0.48 GiB), spark-tools ≤ 1.96 GiB, 0 OOM, 0 swap. Laptop sum ≤ 4.3 GiB.
- Part B, 10 × smoke on one job (5, the STOP, then 5 more): all PASS, 0 DLQ rows per run,
  R12 PASS.
  - Smoke 1 ran R12b, g, h for all 3 replays and recorded the state.
  - Smokes 6-10 record scope default, in_scope empty, 3 skipped, about 13 s for R12
    (VERIFIED in their SUMMARY lines). Smokes 2-5 ran before that field existed.
- Part B memory: job peak ≤ 2.06 GiB, GC ≤ 0.31 %, 0 OOM, 0 swap. Laptop sum ≤ 4.6 GiB.
- Full audit (`verify --all-replays`, once at the end, smoke 10's manifest): 388 s, PASS, every
  rule PASS, R12 all 9 parts 0 over the 3 replays (190 resolutions). R12 took 126 s, of
  which b, g, h 111.5 s (about 37 s per replay); in the default scope it takes about 13 s.
  spark-tools peak 1.88 GiB, 0 OOM.
- Totals: 852 unit tests; 207 Spark tests (slice 2's 168 by collect-only, plus 39 added in
  slice 3, counted per file from the test runs).

### D3.9 Slice 4: gold (full recompute at the newest cut), R13, cut pinning (2026-12-04)
Plan `docs/plans/phase3-slice4-plan.md`, approved with these decisions:
- **Q1 A:** gold refuses (exit 2) while a replay is incomplete: `writer.lease` exists, or
  a replay has `started` and no `completed`. An incomplete replay has no recorded cut, so
  gold could not see its writes anyway; refusing keeps gold from publishing numbers the
  replay is about to change, makes a stuck replay visible, and never runs two batch JVMs.
- **Q2:** the same cut as the last completed run is a no-op ("up to date", 0 versions). A
  run with `started` and no `completed` is resumed at **its own** cut; a table that already
  has its txn (`gold`, run id) is skipped (slice 0 pin P4).
- **Q3 A:** R13 runs with `--layer gold` and with `--layer all --gold`, not in a plain
  `--layer all` (amendment A3). "Not checkable" is exit 2, never PASS.
- **Q4:** a new `spark-gold` service: `./data` read-only, `./data/lake/gold` read-write on
  top. Gold can write nothing but its own tables, even through a bug. Pinned in step 1
  (a write under `/data` fails with EROFS; under `/data/lake/gold` it works). Same image
  and limits as `spark-batch`: `local[2]`, driver 1g, `mem_limit` 2g.
- **Q5:** the live runs, approved as one batch: Part A (0 Kafka writes) + 2 ×
  `make smoke-gold` (about 490 events), including all probes.
- **Q6:** `player_match_stats` is cut (later anti-cheat work).

**The gold tables.**
- Input: S at `cut.silver` ∪ L at `cut.late` (time travel). The DLQ is never an input.
  Each field is read only from the event type that owns it (`team`, `champion_id` from
  picks; `winning_team`, `duration_s` from `match_end`). If S and L share an event id at
  the cut, gold refuses before any write (A6).
- `gold/match_results`: one row per `match_id`. A match's `patch_version` and `region`
  are its single value, else NULL (A8). X-checks: X1 no start or no end, X2 a NULL,
  duplicate or missing `match_seq`, X3 blue ≠ red picks or 0 picks, X4 more than one end.
  `complete` = none of X1, X3, X4; X2 is reported only (A7: in a bad-data run most
  matches have a gap, and a missing pick or end is caught by X3 or X1).
- Soft flags S1-S4, late rows and replayed rows all count ("soft means kept": gold makes
  no decision a gate did not make). DLQ rows never count.
- No run id or timestamp in a gold row, so the same cut gives the same rows (tested:
  `EXCEPT ALL` both ways is empty).
- Writes: each table one `coalesce(1)` overwrite with txn (`gold`, run id); 4 shuffle
  partitions (fixed, not tuned). Audit: `gold/_runs` (append-only; `started` and
  `completed` rows, insert-if-absent on run id + phase; path A1).
- `gold.lease` (created by the host wrapper with `O_EXCL`) stops two gold runs at once.
  Gold may run while the job runs: it reads pinned versions only, and a running batch
  writes beyond the last recorded cut.

**Change 1 at approval: the champion unit is the side (`match_id`, `team`).**
- A per-match count would give a champion 100 % when both teams pick it and one wins.
  `simulator/generator.py` cannot make that (`rng.sample` gives unique champions per
  match), but gold must not depend on it.
- `games` = distinct (match, team) sides of complete matches with a pick of the champion
  on that patch; `wins` = those sides whose team won; `games_with_flags` = those sides
  whose match has a flagged row. So a mirror pick is 1 game and 1 win for the winning side
  plus 1 game for the losing side; the same champion twice on one team is 1 game.
- A pick with a NULL patch is left out of the stats and counted in `_runs`
  `picks_without_patch` (it is still a pick for X3).
- Corpus cases, expected rows written before the code: mirror pick (m13), the same
  champion twice on one team (m14), a NULL-patch pick (m15).
- smoke-gold's evidence rule uses the same unit: per (champion, patch), the stats change
  by the SEA match's sides, and nothing else changes.

**R13 (verify), independent of `streaming/gold.py`.** `streaming/oracle_gold.py` (stdlib)
recomputes both tables from S ∪ L at the newest completed run's recorded cut, against a
hand-written shared corpus (`tests/gold_corpus.py`). An AST test checks that gold, the
oracle and verify do not import each other's gold code. Parts: (a) the run audit, (b) the
run's cut is a recorded control or replay cut, (c, d) each table at its recorded version
equals the oracle's, (e) the counts, (f) the recorded versions carry the run's txn, (g)
no later table version without a run's txn. Tampers T1-T7 fail exactly their planned
parts.

**Change 2 at approval: `.dockerignore` and the image ID.** A `.dockerignore` drops
`**/__pycache__/` and `**/*.pyc` from the build context. Then 3 builds with no change gave
3 different image IDs, while builds 2 and 3 share one linux/amd64 manifest. Docker's
containerd image store gives every build a new top-level (index) ID, even a fully cached
one, so the job's recorded ID can differ from the tag's without any change of content
(WHAT_BROKE; no further digging, at the owner's request).

**Change 3 at approval:** the slice 6 final gate runs verify with `--layer all --gold`
(addendum 4).

**Deviations from the plan, found while building.**
- `heap_peak_bytes` is in gold's log line, not in `_runs` (as replay logs its heap); the
  time column is `recorded_at`. `_runs` also has `picks_without_patch` and
  `picks_without_champion`.
- The overlap guard runs before the `started` row, so a refusal writes nothing (the plan
  had it after).
- `sr.memory_lines` (smoke-replay's D3.8 lines) treats `spark-gold` like `spark-batch`
  and `spark-tools`: STOP only on an OOM kill.

**Results (2026-12-04).**
- Pins (step 1): an overwrite with txn records a `txn` action `delta_log` can read; the same
  txn again writes no version; a `coalesce(1)` overwrite leaves one live file and no
  orphan; the read-write gold mount inside the read-only `/data` works (EROFS elsewhere).
- Spark tests, one container each (D3.5 gate), the 9 files that use slice 4 code: all
  pass, 135 tests, each exit 0, 0 OOM, 0 swap (host `pswpin`/`pswpout` 0 before and
  after). Peaks 1.07-3.70 GiB, none at the 3.8 GiB flag. New files: `test_slice4_pins` 3,
  `test_gold` 16, `test_gold_oracle` 8.
- Totals: 892 unit tests. Spark tests by collect-only (job stopped): **228** in 19 files.
  Before slice 4 that is 201, not the README's computed 207; the README number is fixed in
  slice 6 (addendum 4).
- Part A (the live lake, 0 Kafka writes): run 1 at control batch 236's cut: 10,641 silver
  + 135 late rows, 450 matches, 429 complete (X1 12, X2 41, X3 15, X4 0), 20 stat rows,
  46 s in the job, heap ≤ 0.37 GiB, container peak 1.21 GiB. R13 PASS (all 7 parts 0),
  verify 77 s. `make gold` again: "up to date", 0 versions. A probe `writer.lease`: exit
  2, 0 versions; the probe lease removed.
- Part B, 2 × `make smoke-gold`: both PASS (248 and 269 events; 14.4 and 14.6 min).
  - G1 with the job running, at the newest control cut; G2 at the replay's cut; R13 PASS
    (all parts 0) after each of the 4 runs, 22.5 and 24.5 s for R13 in a full verify.
  - Both probes exit 2 with the lease message; job C/P/T and gold versions unchanged.
  - The replays resolved 32/32 and 29/29 SEA events, nothing else; R12 PASS.
  - Gold evidence, exact: complete matches +1, exactly the SEA match; its 6 sides changed
    6 stat rows (+1 game each, +3 wins); every other row identical.
  - G3: "up to date", 0 versions.
- Memory: no STOP line crossed. Job peak ≤ 1.67 GiB, GC ≤ 0.37 %, 0 OOM, 0 swap.
  spark-gold peaks 0.87-1.34 GiB (heap ≤ 0.52 GiB), spark-batch ≤ 1.47 GiB, laptop sum
  ≤ 4.36 GiB. Reported only: in smoke-gold run 2 one spark-tools (verify) container
  reached its 2 GiB limit (peak 2.00 GiB) and swapped 45 MiB, 0 OOM. Which of the run's
  3 verifies it was is UNVERIFIED (the sampler records no time per container). It is the
  first spark-tools swap seen (slice 3 highest: 1.96 GiB, no swap).

### D3.10 Slice 5: SIGKILL points in the DLQ write, replay and gold; stale-lease takeover (2026-12-11)
Plan `docs/plans/phase3-slice5-plan.md`, approved with these decisions:
- **Q1 A, extended to gold:** a crashed replay or gold run recovers by **re-running the
  same command** (`make replay` with the same id, `make gold`). The wrapper takes the
  stale lease over only if all hold:
  - the lease is readable and (replay) names the same replay id;
  - its `host` is this host and its `pid` is not alive here;
  - no container of the service (`spark-batch` / `spark-gold`) is running (Compose
    service label, so named fault containers count too).
  Takeover is atomic: `rename` the stale lease aside to
  `<name>.stale-<UTC time>-<pid>` (kept as evidence), then the usual `O_EXCL` create; a
  WARNING is logged. If the renamed file is not the lease that was judged (a race), it
  is linked back and the call refuses. Anything else refuses as before.
  `make replay-unlock` / `make gold-unlock` stay operator exceptions: the fallback only
  if the takeover fails, under the plan's section 6 conditions. **The batch needs 0
  lease deletions.** Leases already recorded `host` and `pid`; nothing was added.
- **Pinned first:** replay's `after_step("late")` runs even when no row goes to late
  (tiny-sea has no late rows); otherwise `replay_after_data` could never fire
  (`test_every_step_hook_runs_when_no_row_goes_to_late`).
- **Q2 A:** the 4 Phase 2 points re-run here once on Phase 3 code, with the Phase 3
  control fields (0 DLQ terms for them) and the Phase 3 verify rules. The slice 6 final
  gate then runs 1 point.
- **Q3 yes:** `make gold` while the job is down at `after_late` too (B's late rows are
  already in L beyond the cut: the strong live proof of addendum B), as well as at
  `after_dlq`.
- **Q4 A:** replay points use `simulator/config.tiny-sea.yaml` (tiny, every bad event
  `new_region`; exactly one SEA match per run). `after_dlq`'s run E uses
  `simulator/config.tiny-dlq.yaml` (tiny, `bad_fraction 1.0`, `malformed_json` +
  `unknown_type`; a dry-run seed search gives both keyless and keyed rows).
- **Q5:** the live batch approved as one run (about 290 events in 24 tiny sends), with
  `docker rm` of the 5 stopped `valkyrie-fault-*` containers after their inspect output
  and logs are saved, and the plan's section 9 STOP rules (the job's lines STOP; batch
  and fault containers STOP only on an OOM kill).

**The points.**
- Each process accepts only its own points (`streaming/faults.py` `PROCESS_POINTS`;
  another process's point is a setup refusal, exit 2): silver `after_read`,
  `after_dlq`, `after_late`, `after_silver`, `after_control`; replay
  `replay_after_start`, `replay_after_data`, `replay_after_resolutions` (after its
  `started`, `late` and `resolutions` steps); gold `gold_after_first_table`,
  `gold_after_tables` (after `match_results` and after `champion_patch_stats`).
- `after_dlq` fires only on a batch that wrote DLQ rows (amends D2.6, which needs late
  and on-time rows; `after_dlq` needs both plus DLQ rows).
- Replay and gold markers carry the process and the id (replay id or gold run id); the
  `FAULT REACHED` line carries the same id, and F4 checks both.
- `docker-compose.faults.yml` now sets the fault env for `spark`, `spark-batch` and
  `spark-gold`, and gives `spark-gold` a read-write `./data/faults` mount (its `/data` is
  read-only). `make faults-config-check` includes `--profile batch` and still prints 0.

**How the harness kills a batch job.** smoke-faults starts a child process
(`python -m e2e.smoke_faults --child replay|gold`) that runs the real wrapper
(`e2e.replay_run` / `e2e.gold_run`), so the child takes the lease under its own pid. The
wrapper's launcher runs the job as `docker compose ... -f docker-compose.faults.yml
--profile batch run --name valkyrie-fault-<point>-<ts> -T <service> ...` (no `--rm`, so
the killed container can be inspected; client output to a file, not a pipe), waits for
the marker, and sends `docker kill --signal KILL`. The child then exits, so the lease it
leaves names a dead pid: exactly what a crashed `make replay` / `make gold` leaves.
F4 then reads the marker, the log line, `docker inspect` (137, OOMKilled false), the
state while down, and the recovery's attempt fields. `sr.memory_lines` treats
`valkyrie-fault-*` like `spark-batch`: STOP only on an OOM kill.

**Tradeoffs.**
- The takeover trusts the pid check only on the same host. A lease from another host,
  or with an unreadable pid, is never taken over: that needs an operator.
- The service check is "any running container of the service", not "the one that held
  the lease". It can refuse when an unrelated run of the same service is up; it can never
  take over from a live run.
- Gold points need a cut newer than the last completed gold run, so the batch order puts
  each gold point after a replay point (`BATCH_ORDER`).

**Deviations from the plan, found while building or running.**
- The batch ran in two invocations. Run 1 passed `after_dlq` and `replay_after_start`,
  then stopped (setup, exit 2) at `gold_after_first_table`: the harness stopped the job
  about 1 s after starting it, inside its start-up window, and the stop exited 143
  (WHAT_BROKE). Nothing was written. Fix (owner's choice, harness only): a start counts
  as done only at `tables ready` plus `query started` for bronze and silver.
- Run 2 ran the remaining 8 points in a new order (owner's choice): `replay_after_data`,
  `gold_after_first_table`, `replay_after_resolutions`, `gold_after_tables`, then the 4
  Phase 2 points. Each gold point still follows a replay; no point ran twice.
- The gold lease probe while down calls the wrapper without the service check, so it
  refuses (exit 2). Real `make gold` passes the check and would take the lease over: the
  probe shows the lease blocks a run that cannot prove the holder is dead.
- E is judged by verify's result and every Phase 3 rule PASS, not by smoke-bad's
  evidence table (batch N also holds B, C and A', so that table is "not checkable").
  E's exact DLQ rows are checked from the Delta log while down.

**Results (2026-12-11).**
- Pins (step 1): the `/data/faults` mount is read-write in `spark-gold`, silver stays
  EROFS there, and the default config is read-only; a named `compose run` container
  killed with SIGKILL shows exit 137, OOMKilled false and the service label; the cgroup
  sampler sees it; replay's `late` hook runs with an empty late class.
- Spark tests, one container each (D3.5 gate), 5 files: 76 tests, each exit 0, 0 OOM, 0
  swap (host `pswpin`/`pswpout` 0 before and after). Peaks 2.16-3.78 GiB;
  `test_late_routing` 3.78 GiB is the closest yet to the 3.8 GiB flag (slice 4: 3.70;
  the file is unchanged). Unit tests 952. Spark tests by collect-only: **229** in 19 files.
- **All 10 points PASS** (FIRED by all F4 pieces, the exact end state, verify).
  313 events in 24 sends; run 1 36 min, run 2 103 min. **Lease deletions: 0.** 5
  takeovers (3 writer, 2 gold), each stale lease kept as `*.stale-<time>-<pid>`.
  - `after_dlq`: batch 240 (late 13, on time 26, 10 keyless + 3 keyed E rows). While
    down: the DLQ held exactly E's 13 rows of batch 240 (DLQ v9). Gold while down: run 6
    at control 239's cut (DLQ v8), none of B, C, E's matches, R13 PASS. After the
    restart: the DLQ still v9, control row 240 `dlq_*_already_present` 10 and 3,
    inserted 0; G2 (run 7, control 240) holds B and C, not E; verify E PASS (R8-R12,
    R14) with R13 PASS.
  - Replay points (s = 7, 6, 8 SEA events; 10 older `bad_enum` rows stay rejected):
    each killed with 137, OOMKilled false; gold refused while down (writer lease);
    `replay_after_data` also refused the job's start (exit 2). Re-run of the same id:
    takeover, `resumed`, exit 0, counts (inserted, already_present, resolutions
    inserted, already) = (7, 0, 7, 0), (0, 6, 6, 0), (0, 8, 0, 8) as planned.
    `replay_after_resolutions`' after cut = the four versions read while down. R12 PASS;
    the job then started with guard `resume`.
  - Gold points: run 8 killed after `match_results` (v7, txn 8; stats still v6): the
    resume wrote stats v7 with txn 8 and no new `match_results` version. Run 9 killed
    after both tables (v8, txn 9): the resume wrote 0 versions and only `completed`.
    Then "up to date", 0 versions; R13 PASS (all 7 parts 0).
  - Phase 2 points on Phase 3 code (batches 245, 247, 249, 251): the D2.6 end states
    hold (guard (resume, N - 1, N - 1, N), one control row per batch, the attempt
    fields), all Phase 3 control fields 0, 0 DLQ rows. Gold while down at `after_late`:
    run 10 at control 246's cut while L was already at v58 (beyond the cut, holding B's
    rows): no B or C match in gold, R13 PASS. R4/R5 "not checkable" in fault runs, by
    design (D2.6).
  - Orphan files with rows: 0 at every point.
- Memory: no STOP line crossed. Job peak ≤ 2.17 GiB, GC ≤ 1.9 % per point, 0 OOM, 0
  swap. Fault containers 1.04-1.40 GiB, spark-batch ≤ 1.63 GiB, spark-gold ≤ 1.36 GiB,
  laptop sum ≤ 4.38 GiB. Reported only: one spark-tools (verify) container reached its
  2 GiB limit and swapped 15 MiB, 0 OOM (slice 4 saw 45 MiB once).

### D3.11 Slice 6a: OPTIMIZE, VACUUM, the control-row file, time travel that VACUUM can break (2026-12-11)
Plan `docs/plans/phase3-slice6-plan.md` (6a maintenance, then a STOP, then 6b the final
gate), approved for 6a with these decisions:
- **Q1 A:** OPTIMIZE only silver and the control table, the two the addenda named (silver's
  MERGE reads 250 small files; the watermark read reads the control table). Every
  OPTIMIZEd table loses time travel to its older versions at the first VACUUM 7 days
  later, so late and the DLQ stay out.
- **Q2 A:** "revert" means "not adopted": OPTIMIZE changes only the layout (the content is
  proven identical), so the layout stays and the docs say "no measured gain". `RESTORE`
  is refused by the start-up guard by design (D2.3), and restoring a copy would throw away
  later writes.
- **Q3 A:** VACUUM only the tables whose dry-run list holds only orphans (files no commit
  ever listed). The two gold tables are excluded: VACUUM's commits carry no gold txn, so
  R13g would FAIL on them (`oracle_gold.py`), and their old versions are history worth
  nothing to delete (0.9 MB).
- **Q4 A, with a deadline:** Delta's log cleanup (30 days by default, UNVERIFIED on 4.4.1)
  may delete our oldest commit files from 2026-12-19, during Phase 4. A pin on temporary
  tables only; the 6a report lists every reader that breaks and proposes a dated fix.
- **Q5:** the live batch approved as one batch (about 715 events, 17 runs, two dated
  copies), with one planned pause: the VACUUM dry-run list goes to the owner as
  `phase3-slice6a-vacuum-list.md`, and the real VACUUM runs only after the owner's OK.
- **Q6 A, Q7 A (for 6b):** the final gate's kill point is `after_dlq`; the gate keeps the
  4 smokes (smoke, smoke-bad, smoke-replay, smoke-late).
- **Added to 6b:** a fresh-clone check at the gate commit (lint and unit tests in a clone);
  a scan of `docs/evidence/phase3` for home paths, e-mail addresses, keys and raw payloads
  before it is committed; a wording audit of "exactly-once", "proves" and "guarantees" in
  README and DECISIONS; after the merge, `main^2` == the phase-3 tip.

**Rules fixed before any run:**
- **`coalesce(1)` in `write_control_row`:** kept if a control append adds exactly 1 file
  and 1 `add`, every control test passes, and in the live sequences every new control
  commit adds 1 file and no new control orphan appears. Otherwise reverted.
- **OPTIMIZE keep rule** (addenda 2 and 3, D3.3): the same sequence before and after
  (Spark stopped, 7 × `make smoke`, 1 × `make smoke-late`). `before` and `after` = the
  median silver addBatch over smokes 4-7; `spread` = max − min of the before values.
  Kept iff `after < before − spread`, and both sequences pass correctness and the job's
  memory lines. The other timings are reported with no verdict.
- **OPTIMIZE and VACUUM preconditions** (exit 2 otherwise): the job container stopped;
  both leases (`writer.lease`, `gold.lease`) taken with `O_EXCL` and held to the end;
  P == C == T; caught up (bronze's newest version is the one silver's batch C consumed;
  the newest recorded cut equals the current versions of silver, late, DLQ and
  resolutions, ignoring commits with no data change); no incomplete replay or gold run.
  VACUUM also needs the newest gold run at the newest cut. Rule #6 (exact since the
  overnight STOP, below): no file a VACUUM deletes is listed by a version a pinned cut reads.
- **VACUUM:** `RETAIN 168 HOURS`, never less (refused by the wrapper and by Delta); a dry
  run first; an independent list from the Delta log and the directory; going on needs
  dry run == independent list file by file, every orphan 0 rows, no listed file in the
  newest version, no removed file listed. A dated copy of `data/lake`,
  `data/checkpoints` and `data/status` (`cp -a`, sha256-checked) before OPTIMIZE and
  before VACUUM.

**Pins V1-V7 (2026-12-11, `tests/spark/test_slice6_pins.py`, temporary tables only).**
"7 days later" is simulated by deleting removed files by hand, and old commits by setting
log-file times back; no retention is shortened and no safety check is turned off.

| Pin | Answer (VERIFIED) |
|---|---|
| V1 | At a version whose data files are gone, `count()` answers from the log's statistics; a row read fails (`FileNotFound`) |
| V2 | Then R12 (`replay_section`) raises; R13 catches the read and says "not checkable" |
| V3 | OPTIMIZE of silver and control, then one more batch: guard `resume`, the same verify result (no failing rule) and the same ids as a lake without OPTIMIZE |
| V4 | VACUUM writes `VACUUM START` and `VACUUM END` even when it deletes nothing; on control, late, DLQ and resolutions the job and verify are unchanged; on a gold table R13g FAILs, and only R13g |
| V5 | No commit file was deleted by Delta's log cleanup in any case tried: commits and checkpoints 0-20 forty days old (the boundary on checkpoint 20); 0-24 forty days old; `logRetentionDuration` 7 days with 0-20 ten days old; each time a checkpoint at 30 and a second listing 20 s later. Why: UNVERIFIED here; found in Phase 4 (D4.1): V5 gave every aged file one file time. A `logRetentionDuration` below 7 days is refused (it must be ≥ `deletedFileRetentionDuration`) |
| V6 | `spark.databricks.delta.vacuum.enforceTimeTravelWithinDeletedFileRetentionDuration` is `true` by default: Delta refuses time travel to a version whose commit (file time; no in-commit timestamps here) is older than 168 h, unless it is the newest version, **with or without VACUUM**. With the setting `false` the version reads |
| V7 | The silver stream, with Delta's default, resumes when its next bronze version is 8 days old and bronze has moved past it (the whole lake aged 8 days, then a fresh bronze commit): guard `resume`, every rule PASS |

**V6 contradicted the plan (STOP, `docs/plans/phase3-slice6a-stop-v6.md`).** The plan said
old replay cuts stay readable until a VACUUM after an OPTIMIZE. On the live lake 5 of the 8
replays already had refused cut versions (slice 3: every version 12.8 days old; slice 4:
late v55 and resolutions v3), with no VACUUM ever run. Decisions (project owner):
- **D1 A:** verify, which is read-only, sets the V6 setting to `false` in its own session,
  and asserts there that `spark.sql.files.ignoreMissingFiles` is `false`, so a missing
  file can never be skipped silently. The refusal guards against reading a version whose
  files VACUUM deleted. Our tables are append-only and VACUUM deletes only files no
  version lists (Q3 A), and if a file is missing anyway, a row read fails loudly (V1) and
  R12/R13 say "not checkable". Test: verify reads an 8-day-old version.
- **D2 B, extended to replay:** every process that reads a recorded cut sets it the same
  way: verify, gold and replay (a resumed run after more than 7 days). The streaming job
  does not (V7: it needs no time travel). Tests: a gold run and a replay resumed at an
  8-day-old cut.
- **D3:** V5 redone as above; the 6a report lists the readers that would break if Delta
  ever cleaned the log, with a dated fix proposal.
- **New pin V7** (the live job's risk): PASS, so no STOP.

**What 6a built (code steps 1-10; the live batch and its numbers are in the 6a report):**
- **The control row's one file (step 1).** `write_control_row` coalesces its one-row frame
  to one partition. Before, every empty partition of the job's `local[2]` wrote an empty
  file no commit lists (D3.2 P7; 252 in the live control table). Test: a 2-partition
  frame now adds exactly one file and one `add`; without the fix it leaves one orphan.
- **`streaming.maintenance` (step 2)** runs in `spark-batch`: `optimize` (the rows at the
  new version EXCEPT ALL the rows before, both ways, must be empty), `vacuum-dry`,
  `vacuum`, and `check-versions`. RETAIN is never below 168 hours; the two gold tables are
  never vacuumed (Q3 A, pin V4); the listing parallelism is 2 (P5). `check-versions` reads
  every file of every version and compares the rows with the Delta log's count: a plain
  `count()` at a version is answered from the log's statistics (V1) and would not notice
  a deleted file.
- **`e2e.maintenance_run` (step 3), `make optimize` / `vacuum-dry` / `vacuum`.** On the
  live lake: the job must be stopped; both leases (`writer.lease`, `gold.lease`) are taken
  with one token, so the job, a replay and gold all refuse meanwhile; then P == C == T,
  caught up (bronze's newest version consumed, no data commit after the newest recorded
  cut), no incomplete replay or gold run, and for VACUUM gold at the newest cut and
  rule #6 (below). A refusal writes nothing and leaves no
  lease; a failed check after the job keeps the leases. `BACKUP=label` copies lake,
  checkpoints and status (file times kept) and checks every file's sha256 on the copy.
  `LAKE=` runs on a copy under `data/` instead (no lease). `make lake-backup BACKUP=label`
  takes only the copy, under the same preconditions (copy #1, before the trial on a copy). The real VACUUM needs
  `CONFIRM=1`, the approved dry-run file (`APPROVED=`), and tables that are "eligible" in
  it (orphans only); the files it deleted must equal the approved list.
- **The independent VACUUM list (step 4, stdlib):** data files no commit ever listed,
  older than the retention (their rows from the parquet footer), plus files a `remove`
  removed before the retention that the newest version does not list. Delta's dry run
  must equal it, file by file.
- **Recorded-cut readers (step 6, D1 A / D2 B):** `allow_recorded_cut_reads(spark)` is
  called by verify (`verify`, `verify_silver`, `gold_section`), `run_gold` and
  `run_replay`, and by the maintenance job; never by the streaming job. R12 no longer
  raises when a replay's cut does not read: the replay is listed in `unreadable_cuts`, R12
  says "not checkable" (a failing part still makes it FAIL), the R12 state is not
  recorded, and verify's result is NOT CHECKABLE (exit 2). Pin V2 was updated for this.
- **Per-rule verdicts (step 8):** every smoke SUMMARY carries `verify.rules`, each rule's
  verdict copied from verify's JSON, with the R12 and R13 part counts; smoke-faults keeps
  them per run.
- **`bench/smoke_measure.py` (step 9, report-only):** the job's step timers per batch
  (`wm_read_ms`, `d_open_read_ms`, `merge_ms`, `cut_ms`, `dlq_ms`) and `files_read`. Delta
  4.4.1 writes no "files scanned" metric for an insert-only MERGE (VERIFIED on a live
  commit), so `files_read` is the Spark UI scan metric the smoke already measures
  (`silver_evidence.merge_scan`).

**The after-sequence STOP and its decisions (2026-12-11; `docs/plans/phase3-slice6a-stop-r4.md`).**
After smoke 4 of the after sequence failed R4 and R5: 3 events labelled on time were in
`silver_late`. Every other rule passed, and nothing was lost or doubled (WHAT_BROKE).
Decisions (project owner):
- **The rule: in backfill, the band labels hold only if the run's span is below W.** A
  backfill timeline ends at "now", and every event is labelled on time. When Kafka splits
  the run into two silver batches, the first batch lifts the watermark to its newest event
  minus W. An event of the run older than that is then routed late, as R6a says it must,
  although its label says on time. That cannot happen if the run's span (newest minus
  oldest event_time) is below W.
- **S1 A:** the plain smoke's span is below W by construction. `simulator/config.smoke.yaml`
  has 2 matches of 20-30 s, 5 s apart, so a run spans at most 5 + 5 + 2 × 4 + 30 = 48 s
  against W = 60 s (`simulator.generator.max_timeline_span_ms`).
  - `tests/unit/test_smoke_span.py` pins the bound, checks it on 300 generated runs per
    config, and pins why the tiny config could not stay: its bound is 138 s, and every
    tiny run spans at least 62 s.
  - smoke-dupes follows, because it sends the smoke mode twice.
  - smoke-faults keeps its runs A and A' on the tiny config explicitly: A' must repeat A's
    event ids, and the points were pinned with that timeline.
- **Where R4/R5 are judged** (code reading, plus every R4 verdict saved in a SUMMARY under
  `docs/plans` and `data/e2e`, counted once per run):

  | Mode | Config, pace | R4/R5 | Why an on-time label holds |
  |---|---|---|---|
  | `make smoke` | `config.smoke.yaml`, backfill | judged when isolated (42 saved runs PASS; 1 FAIL before S1) | span ≤ 48 s < W |
  | `make smoke-dupes` | `config.smoke.yaml` (both sends), backfill | judged (1 PASS) | span ≤ 48 s < W |
  | `make smoke-late` | `config.late.yaml`, realtime × 10 | judged (7 saved runs, all PASS) | realtime-paced (below) |
  | `make smoke-restart` | tiny (62-138 s), backfill | judged when isolated (not saved before S2) | **neither:** one silver batch (below) |
  | smoke-faults `inside_bronze` (runs D) | tiny, backfill | judged when isolated | **neither:** one silver batch (below) |
  | smoke-faults silver points, runs A, B, C, A' | tiny | never judged: not isolated by construction (9 saved point results: A, B and C all "not checkable") | - |
  | smoke-faults E (`after_dlq`), replay points R | `tiny-dlq`, `tiny-sea` (bad data 100 %) | never judged: bad-data run | - |
  | `make smoke-bad`, `smoke-replay`, `smoke-gold` | `config.bad.yaml` (bad data 20 %) | never judged: bad-data run (8 saved runs: 3 + 3 + 2) | - |
  | smoke-faults gold points | no sends | - | - |
  | `make demo` | `config.yaml`, 20 matches, backfill, sent with the job running | judged when isolated (for example on a fresh lake) | **neither: span up to about 50 min. A known limit (below).** |

  - **Realtime-paced:** an on-time event is sent at its event_time (a slight one at most
    0.5 W later). Every row of an earlier batch reached Kafka before it, and the job counts
    a row at most at its Kafka time. So the watermark stays at least W behind an on-time
    event and at least 0.5 W behind a slight one, less a few milliseconds of producer
    delay.
  - **One silver batch:** smoke-restart and smoke-faults' `inside_bronze` send the whole run
    while the job is down. It then reaches bronze in one batch (at most 50,000 offsets per
    trigger) and silver in one batch (at most 1,000 files per trigger). A batch's watermark
    comes only from earlier batches, so the run's own rows cannot route its own events.
    This is a third reason, not one of the two above.
  - Why A, B and C are never isolated: B's timeline is 30 min old and C and A' come after
    it. C is sent at least 80 s after A ends. A' is sent after C, and every tiny run spans
    more than W.
  - `make demo` can fail R4/R5 the same way smoke 4 did, and the two "one silver batch"
    modes rest on that third reason: decided below (the overnight STOPs, decisions 2
    and 3).
- **S2:** a failing verify keeps every rule's verdict in the SUMMARY. `orchestrator.verify()`
  fills the SUMMARY before it raises. smoke-restart's evidence, smoke-replay's "same id
  again" verify and smoke-faults' `inside_bronze` attempts now save `rule_verdicts` too.
- **S3: OPTIMIZE is "not adopted"**, by the keep rule fixed before measuring (Q2 A).
  - A keep needs `after` < 5,564 ms (before 14,714 ms minus spread 9,150 ms) and a complete
    after sequence that passes. The after sequence did not pass, and no after smoke was
    under 15,468 ms.
  - It is not re-run: the changed smoke config would also break before/after
    comparability.
  - The evidence it leaves (after smokes 1-3, report only): `files_read` (the MERGE scan)
    32-38 → 3-5; merge 2,972-2,996 ms against 3,358-3,784 ms for smokes 2-3; addBatch
    19,087 and 16,290 ms against 16,706 and 16,040 ms.
  - The OPTIMIZE stays in place: its content is proven identical. README does not
    recommend OPTIMIZE, and no routine OPTIMIZE is scheduled.

**The overnight STOPs and their decisions (2026-12-12; `docs/plans/phase3-slice6a-overnight.md`).**
Two STOPs: the live VACUUM dry run was refused by rule #6, and the whole Spark suite at the
pause commit (`62504b0`) failed one test. Decisions (project owner):
- **1. Rule #6 is exact (V-A, refined).** The old rule was a proxy: every pinned cut had to be
  at or after each cut table's newest OPTIMIZE, because an OPTIMIZE removes files that older
  versions still list. Slice 5's last replay read silver v233 and the OPTIMIZE is v269, so
  the live dry run was refused; its advice ("run one smoke and make gold first") cannot
  move a replay's cut (WHAT_BROKE). Now:
  - **The rule:** no file in the VACUUM list may be listed by a version a pinned cut reads:
    the newest control cut, the newest completed replay and the newest gold run, per cut
    table (silver, late, DLQ, resolutions). Read from the Delta log's JSON commits
    (stdlib). A cut table whose log cannot be read from commit 0, or a pinned version the
    table does not have, counts as a conflict.
  - **The dry run reports it** (`rule6` in the MAINTENANCE line and the saved list), never
    as a failure. **The real VACUUM refuses** (exit 2, before the copy and the job): it
    checks the approved list plus the independent list recomputed at that moment, which
    adds the files that aged since the dry run.
  - A real VACUUM on a copy is refused (the rule reads the live lake's cuts); a dry run
    on a copy says "not checked".
  - Under Q3 A this is a second line of defence: an orphan is in no version, so it never
    conflicts, and a removed file already makes its table ineligible.
  - Tests: 5 unit tests (`tests/unit/test_maintenance_run.py`) and one Spark test on a
    real Delta table (`test_rule6_a_file_a_pinned_cut_reads_is_listed_by_vacuum_and_refused`):
    an OPTIMIZE whose tombstones are 8 days old, Delta's dry run lists the 3 files it
    removed, a replay pinned at v1 is refused with the files of v0 and v1, and a cut pinned
    after the OPTIMIZE blocks nothing.
  - After the VACUUM, if `gold/_runs` is in it: `make verify LAYER=gold` must give R13 PASS
    (its VACUUM START and END commits are on the gold runs table).
- **2. `make demo` and R4/R5: a known limit** (README, Known limits). A demo run spans up to
  about 50 min and is sent while the job runs, so verify can fail R4/R5 on an isolated
  demo run with nothing lost. The exact gate (verify judges R4/R5 only for a run that is
  realtime-paced, spans less than W, or reached silver in one batch; otherwise "not
  checkable") is **Phase 4's first item**.
- **3. smoke-restart and `inside_bronze`:** "one silver batch" is accepted as the reason
  their on-time labels hold (above). Phase 4's gate will enforce it.
- **4. The failed test** was the test, not the code: it deleted the file whose random name
  sorted first, so it passed about 1 time in 3 (WHAT_BROKE). It now deletes the file the
  commit of version 0 added and asserts versions [0, 1, 2]; a second case deletes version
  1's file and asserts [1, 2].
- **5.** The 11 Spark files the STOP left unrun ran at `62504b0` first, for information only
  (any failure: STOP). All 11 passed: 115 tests, every file exit 0, 0 OOM kills, 0 swap;
  the highest anon peak 3.101 GiB (`test_verify_oracle.py`), none flagged; 4,227 s. The
  fixes then commit as X'; 6b's gate runs at X'.

**The VACUUM hardening and the live VACUUM (2026-12-16).** The 12 Dec list was not approved
in time, so it was 4 days old. Decisions (project owner):
- **Hardening first** (`4c008e4`):
  - **The approved list's age:** the real VACUUM refuses a dry-run file older than 24
    hours, or without its `saved_at` time (the dry run now writes it).
  - **The checked list:** under both leases, every file VACUUM may delete in the next hour
    (the independent list at now + 1 h) must be in the approved list or be an orphan with
    0 rows (one that aged since the dry run; each is named). A removed file is never
    allowed (Q3 A), and neither is an orphan with rows. The look-ahead covers files that
    age between this check and the VACUUM.
  - **Delta's own DRY RUN right before the VACUUM:** the job gets that list with
    `valid_until` (now + 1 h) and runs Delta's DRY RUN of every named table right before its
    VACUUMs. Any listed file not in the checked list refuses the run (exit 2, nothing
    deleted). No VACUUM starts after `valid_until`.
  - **After the VACUUM:** every deleted file must be in the checked list.
  - Tests: 10 unit tests and one Spark test on a real Delta table (a file outside the list
    refuses, and both orphans stay; with both allowed, VACUUM deletes exactly them and
    every version still reads).
- **Pre-approval:** the VACUUM was pre-approved only if a fresh dry run's list equalled the
  12 Dec list (control 239, late 42, replays 10, gold_runs 10), plus at most aged orphans
  with 0 rows in those 4 tables, each named, and rule #6 had no conflict. Otherwise STOP.
- **Results (VERIFIED, `docs/plans/phase3-slice6a-report.md`):**
  - **The fresh dry run** (copy #3 first) listed the same files as on 12 Dec, file for
    file, with 0 new. Rule #6: no conflict. The pre-approval held.
  - **The VACUUM** deleted 301 files (1,074,942 bytes) from control, late, replays and
    gold_runs: exactly the approved list. Delta's DRY RUN right before it listed the same
    239, 42, 10 and 10, and 0 orphans had aged since. Each table got only `VACUUM START`
    and `VACUUM END`; every file a version lists is on disk; check-versions read every
    version with 0 mismatches.
  - **After it:** `make verify LAYER=gold` gave R13 PASS (all 7 parts 0, 0 behind the
    newest cut), and one `make smoke` (12 events) passed every rule.

### D3.12 Slice 6b: the final Phase 3 gate (2026-12-16)
Plan `docs/plans/phase3-slice6-plan.md` section 11, run at **`393f6b6`** with a clean
`git status`, after `make spark-stop && make down && make up`. Outputs:
`docs/evidence/phase3/gate/` (`fb57cf6`).
- **Results (VERIFIED):** lint and unit tests exit 0 (1006 passed), also in a fresh clone;
  248 Spark tests in 22 files, one JVM each, all passed, 0 OOM kills, 0 swap (highest anon
  3.595 GiB of 4 GiB), 9,027 s; the live batch (smoke, smoke-bad, smoke-replay, smoke-late,
  the `after_dlq` kill point, gold) all PASS, 787 Kafka events; the final verify
  (`LAYER=all --gold --all-replays` on smoke-late's manifest) PASS with R12 all 9 parts 0
  over all 9 replays and R13 all 7 parts 0; the job's memory lines clean (peak 2.417 GiB);
  `make faults-config-check` printed 0. Every gate rule of plan 11.1 held.
- **Ruling 4.1 A (project owner): R4/R5 for the gate are smoke-late's own verdicts** (PASS,
  isolated, margin 1,018 s), per D2.5. The final verify said "not checkable" for R4/R5
  (margin -651,476 ms): the `after_dlq` runs, sent after smoke-late in the plan's order, put
  events inside smoke-late's window. Plan 11.2 was wrong to say the final verify judges
  R0-R14 in one call; with any run after smoke-late it cannot judge R4/R5. The README and
  the tag message say where the gate's R4/R5 come from.
- **Ruling on Delta's log cleanup (project owner):** the `read_commits` gap check (it raises
  when commit 0 is missing or a version is skipped, so the log readers fail loudly instead
  of under-counting) lands **right after the merge, as Phase 4's first commit, by
  2026-12-18**. It is not in this gate.
- **Landed (Phase 4's first commit, 2026-12-18):** `read_commits` raises `DeltaLogError` when the log has no JSON commit 0 (an empty log too) or skips a version; `DeltaLogError` is now a `ValueError`, so `maintenance_run`'s rule #6 and checked list, which refuse on `ValueError`, still refuse cleanly. Tradeoff: after a cleanup, readers that need only recent commits (`operations_after`, `data_change_commits`, `last_operation`, `gold.version_of_txn`) stop too, and the smoke's MERGE scan evidence raises instead of reporting "not measured", until checkpoint-aware reads (6a report section 8, fix 2). Superseded by D4.1: Delta's log cleanup is off on every table, so no commit file of ours is deleted, and checkpoint-aware reads are not built.
- **Phase 4 commit 2 (2026-12-18, owner's ruling: option A, narrowed):** `e2e/silver_checks.merge_scan_evidence` catches `DeltaLogError` from `read_commits`, by name, and returns `measured: false` with its message, so `make smoke` reports the MERGE scan as not measured after a log cleanup instead of ending in a traceback; any other error from `read_commits` (a plain `ValueError`, a missing `_delta_log`) still raises. Tradeoff: catching `ValueError` would be shorter, but since `DeltaLogError` is a `ValueError` it would also hide a malformed commit.
- **Observed, not a gate rule:** during the kill-point run the WSL VM's clock lost about
  754 s against the wall clock (the laptop most likely slept; cause UNVERIFIED). The run's
  own times are from a monotonic clock and leave the pause out; its checks all passed.
- **README (11.3):** a Phase 3 section in the Phase 2 shape. Every number in it is traced in
  `docs/plans/s6/readme-trace.md`. Three numbers without a traced source were removed
  ("about 1-2 min" for `make replay`, "about 1 min" for `make gold`, the "2.2" of
  vacuum-dry's "2.2-2.3 min"), and ranges were widened by the gate's runs.

---

## Phase 4: correctness under failure

### D4.0 Phase 4's order and decision rules (2026-12-18)
Plan `docs/plans/phase4-plan.md`, approved by the project owner on 2026-12-18 with decisions
D1-D5 and changes C1-C7 (its section 0). This entry records the order of the work and the
rules fixed before any measurement.
- **Log protection goes first,** before the exact R4/R5 gate that D3.11 called "Phase 4's
  first item":
  - Delta's log cleanup is a dated loss that cannot be undone. From 2026-12-20 00:00 UTC, the
    next checkpoint written on bronze, silver or the control table deletes their oldest
    commit files. (Delta 4.4.1 cleans up right after it writes a checkpoint, files older than
    30 days by file time, the cutoff moved back to the start of that UTC day; plan 5.2-5.3.)
  - A checkpoint cannot give a commit file back: it keeps no commitInfo, no older txn and no
    files of older versions. Verify's R12h, R13f and R13g, time travel to recorded cuts,
    VACUUM's independent list and gold's resume need every commit (plan 5.4).
  - Bronze's next commit (v350) and control's (v320) write a checkpoint.
  - The R4/R5 gate fixes a false FAIL on runs where nothing is lost. It can wait two days.
- **The owner's decisions (2026-12-18):**
  - D1: cleanup off on every table (`delta.enableExpiredLogCleanup=false` on the 10 live
    tables, and on new tables through a session default); the strict readers of `bbdfa60`
    stay; no checkpoint-aware reads. This replaces fix 2 of the slice 6a report (section 8).
  - D2: no long `delta.logRetentionDuration` as a second guard.
  - D3: R4/R5 are judged under condition (c), "kept up": each keep row's batch started less
    than W after the row's event time. Whether (c) also makes isolation redundant is checked
    first, and adopted only with a proof and a test.
  - D4: Kafka's topic ID and topic recreation are in Phase 4 (slice 8b). D1.16 deferred them.
  - D5: a Spark test container near its 4 GiB limit is REPORTED, not a STOP; only an OOM kill
    stops. For Phase 4 this replaces D3.5's "a split test file still over 3.8 GiB is a STOP".
- **Decision rules for all of Phase 4** (plan 4b), fixed before any measurement. A STOP
  halts the slice; the report goes to the owner and nothing more runs until they decide. A
  STOP is never re-run to make it go away. STOP on:
  1. a lost event (verify's count rules R0-R3 and R7, R10c, R14, R15);
  2. a duplicate (R9; a Kafka offset twice in bronze, R0; two control rows for one batch;
     gold counting twice, R13);
  3. a failed test, pin or harness check; a judged oracle FAIL; a guard that refuses a start
     it should accept;
  4. the live job's memory lines (D2.5, D3.3, D3.6): container peak > 2.8 GiB; growth
     > 0.1 GiB between back-to-back runs after 3 warm-up runs; heap > 1.6 GiB; GC > 10 %;
  5. an OOM kill of any container;
  6. less than 10 GB free on C: (`Get-PSDrive C`), checked before every long run. WSL's
     `df` shows the size of WSL's virtual disk, not the space left on C:.

  REPORTED, never a stop: "not checkable" verdicts and their reasons, timings, where each
  kill landed, NMT numbers, thread counts, test containers' anon peaks, orphan files of killed
  writes, producer retries, the restarts a harness had to do, C:'s free space.
- **Slice order:** 1 log protection; 2 the exact R4/R5 gate; 3 smoke-faults' computed wait;
  4 the start-up SIGTERM gap; 5a duplicates, shuffle and bad copies (manifest v5); 5b a valid
  copy resolves its DLQ entry (D3.1); 6 NMT; 7 random-moment kills; 8 broker restarts; 8b
  topic ID and recreation; then the final gate. Fixes come before the chaos runs that test
  them, and the native-memory measurement before the long runs it should watch.
- **Tradeoff:** the order delays the R4/R5 fix, so `make demo` can still FAIL R4/R5 with
  nothing lost (the known limit of D3.11) until slice 2 lands.

### D4.1 Delta's log cleanup is off on every table: the live ALTER, a session default, start-up checks (2026-12-18)
Plan `docs/plans/phase4-plan.md` section 5 (slice 1); the owner's decisions D1 and D2 (D4.0).
- **The guard is one table property,** `delta.enableExpiredLogCleanup = false`. Delta 4.4.1
  cleans a table's log only right after it writes a checkpoint, and only while that property
  is true, its default (plan 5.2, read from the jar). With it false, Delta never deletes a JSON
  commit or a checkpoint of ours, so every reader that needs the log from version 0 keeps
  working: verify's R12h, R13f and R13g, time travel to recorded cuts, VACUUM's independent
  list, gold's resume, the maintenance checks (plan 5.4).
- **Three parts:**
  1. **The 10 live tables,** one `ALTER TABLE ... SET TBLPROPERTIES` each (a commit that
     changes only the metadata), by `make log-protect CONFIRM=1 BACKUP=pre-log-protect` on
     2026-12-18, 12:10:59-12:12:07 UTC, exit 0, after a dated, sha256-checked copy
     (`data/backup/20261218T121103Z-pre-log-protect/`). `make log-check`: 10 of 10 protected,
     every JSON commit 0..N. Rehearsed first on a fresh copy of the live lake: run 1 was
     killed after 4 tables, run 2 took over its own stale leases and did the other 6, run 3
     did nothing.
  2. **New tables:** `DELTA_CONF` (`streaming/spark_session.py`) sets the session default
     `spark.databricks.delta.properties.defaults.enableExpiredLogCleanup = false`, so every
     session of ours (the job, gold, replay, maintenance, verify, the Spark tests) creates
     tables with the property.
  3. **Start-up checks:** the job, gold and replay refuse to start (exit 2, not overridable)
     while a table they write exists without the property in its JSON log
     (`streaming/log_protection.unprotected`), before any write. The job checks bronze and its
     6 silver tables (silver, control, late, DLQ, resolutions, replays); gold its 3 tables;
     replay silver, late, resolutions and replays. A table that does not exist yet is created
     by the process's own session, with the property.
- **Pins** (`tests/spark/test_phase4_log_pins.py`, temporary tables, log files aged by
  setting their file times back):
  - L1: cleanup fires. Checkpoint 30 deleted JSON 0-19 and checkpoint 10 of a table aged
    40 days with increasing file times; time travel to version 5 failed; `read_commits`
    refused the log.
  - L1b: one file time for every aged file: nothing deleted (V5's cause, below).
  - L1c: the cutoff is the start of the UTC day 30 days back.
  - L2: the property false before the aging: nothing deleted.
  - L2b: the ALTER's own commit on checkpoint version 30, groups already expired: nothing
    deleted.
  - L4: the default reaches every create path of ours, read from version 0's JSON
    (createIfNotExists for bronze, the silver job's 6 tables and gold `_runs`; gold's
    DataFrame overwrite for its result tables); a property set at creation wins; an existing
    table does not get it; gold's overwrite of an existing protected table keeps it, with
    the default unset and with it "true" (owner, 2026-12-18).
  - L5a, L5b: a stream through an ALTER of its source, and the job's own silver query
    through the ALTER of all 7 tables of its lake: no row re-read or skipped, verify's rules
    PASS, metadata unchanged except the property.
  - L6: our readers on a log Delta itself cleaned: `read_commits` raises, rule #6 reports
    "not checkable" and the real VACUUM refuses, the MERGE scan evidence is "not measured",
    `latest_txn_in_commits` says incomplete, `table_state` raises, `make log-check` says
    incomplete and not protected, and the start-up check refuses.
  - The start-up checks: each refuses a table it writes before any write (versions
    unchanged), names each table, also refuses a value "true", and passes after the ALTER.
- **D3.12's "until checkpoint-aware reads"** no longer applies: with the property on every
  table, no commit file of ours is deleted, so `read_commits` never meets a cleaned log.
  Checkpoint-aware reads are not built (D1). They would matter only if cleanup were turned
  back on.
- **Pin V5 (D3.11), its cause VERIFIED:** V5 gave every aged file one file time, and Delta
  then deletes nothing (L1b). V5 keeps its numbers and now creates its tables with cleanup
  on (C2), since the session default would otherwise turn it off.
- **`make log-check`** also lists the temp files an interrupted write left in a log (the
  rehearsal's kill left `.00000000000000000016.crc.<uuid>.tmp` and its Hadoop `.crc` in the
  DLQ's log); reported, never a failure (owner, 2026-12-18).
- **Tradeoffs and limits:**
  - the logs grow without bound (bronze's is 20 MB at 351 commits);
  - each live table took one metadata-only commit; on the gold result tables it fails R13g
    until the next `make gold` (plan 5.8 steps 3-4);
  - the start-up check reads JSON commits back to the newest metadata action, so its cost
    grows with the commits since then (not measured);
  - OPTIMIZE and VACUUM check the property too (owner, 2026-12-20): `make optimize` and
    `make vacuum` refuse (exit 2) while a named table exists without it, in the wrapper
    before any lease or backup, and again in the job before Spark starts. VACUUM DRY RUN and
    check-versions write no commit and are not checked; log-protect is the op that sets it;
  - production would keep cleanup on with a retention sized to its audits, and keep audit
    facts in tables (plan 5.10).
- **Landed (live steps S1.2-S1.5, 2026-12-20; slice 1 report part 2):** the job started on the rebuilt image with no refusal (`tables ready`, bronze and silver `resume`); `make smoke` PASS, 10 of 10 events, every rule it checks PASS, job peak 1.779 GiB; silver's checkpoint 300, written after the 2026-12-20 00:00 UTC deadline while 21 of silver's JSON commits were older than the 30-day cutoff, deleted nothing (silver's log JSON 0-300, no gap); `make gold` run 14 at cut silver 300; `make verify LAYER=gold` PASS with R13a-g all 0 (R13g passes again: gold's newest commits come after the ALTER); `make log-check` 10 of 10 complete and protected, 0 temp files.

### D4.2 R4/R5 are judged only where the band labels hold: the labels gate (2026-12-20)
Plan `docs/plans/phase4-plan.md` section 6 (slice 2), with change C6 of its section 0; the
owner's decision D3 (D4.0). It fixes the known limit of D3.11: `make demo` could FAIL R4/R5 with nothing lost.
- **Why.** R5 says every event the manifest labels "keep" (on time or slightly late) is in
  silver; R4 says everything in late was labelled "may_drop". The labels are fixed when the
  run is generated. They hold only if no row can push the watermark (W = 60 s) past a keep
  event. D2.5's isolation gate covers other runs' rows; nothing covered the run's own rows.
- **The gate** (`streaming/oracle.labels_gate`), next to the W check and isolation, both
  unchanged. R4/R5 are judged only when one of these holds; otherwise "not checkable: labels
  may not hold (...)", with the numbers of all three:
  - **(a) one silver batch:** every row of the run in S ∪ L has the same (query id, batch
    id). wm(N) is computed from batches before N only, so the run cannot move it.
  - **(b) own span under W:** own_max < min_t + W, isolation's formula on the run's own
    keyed bronze rows (min_t: earliest event_time; own_max: latest clamped time, the job's
    clamp; rows without a Kafka time or past the 5-minute future tolerance never count).
  - **(c) kept up:** for every keep row found in S ∪ L, `processed_at` of the batch that
    inserted it minus its event_time < W, and its Kafka time <= that `processed_at` (a
    clock check: a row cannot be in Kafka after the batch that read it started). A keep row
    without a Kafka time or a batch start fails the check. Keep rows that are missing do
    not count here; R2 and R5 judge them.
  - Verdict order: W check, labels, isolation. The R4/R5 counts are computed whenever the W
    check holds and REPORTED; they decide only when every gate holds.
- **What R4/R5 still catch.** Under the gate a correct job never routes a keep row late, so
  a judged R4/R5 FAIL means a lost keep row (with R2), or a watermark that ran ahead of
  time. A Spark test shows the second one: a control m_k raised as if the clamp were
  skipped, the rows routed by it; R6a-d stay quiet (the job is consistent with its own
  control table), and only R4/R5 FAIL.
- **C6: does (c) make isolation redundant? The proof** (each step checked in the code):
  1. The watermark counts a row by its clamped time least(event_time, Kafka time); a row
     without a Kafka time, or past the future tolerance, never counts
     (`streaming/silver.py` `clamped_event_time`, `batch_counts`).
  2. m_k, batch k's `batch_max_clamped_event_time`, is the max clamped time of batch k's
     rows, so m_k <= the latest Kafka time of a row batch k read.
  3. wm(N) = max{m_k : this query's control rows, k < N} - W, or -infinity in the snapshot
     (`streaming/watermark.py` `watermark_us`, `silver.prior_max_us`).
  4. Every row of batch k < N was produced (and stamped: the simulator's `produce()` sets no
     timestamp, so Kafka's CreateTime is the producer's clock at send), read by bronze, then
     read by silver's batch k, which ended before batch N started. `processed_at` of batch
     N is `datetime.now(UTC)` at the start of `process_batch`. So every such Kafka time is
     < processed_at(N), on one clock (assumption, plan section 15 limit 10).
  5. From 1-4: wm(N) < processed_at(N) - W. Under (c), a keep row e of batch N has
     event_time(e) > processed_at(N) - W > wm(N), so the job routes it to silver, whatever
     any row of any run did. So isolation adds nothing for (c).
- **Test (Spark, `tests/spark/test_verify_labels.py`)**, each case judged with isolation
  deciding and without it under (c):
  1. a foreign row in an earlier batch moves wm(N) past a keep row (the job routes it
     late): the keep rows' waits are >= W, so (c) does not hold; "not checkable" both ways;
  2. a foreign row inside the run's window that is in no batch: isolation says "not
     checkable"; (c) holds, so without isolation R4/R5 are judged and PASS;
  3. the isolation cases of `test_verify_oracle.py` on a lake where (c) holds: with
     isolation as before; without it, every case PASS, never FAIL.
- **Decision on C6: ADOPTED (owner, 2026-12-20), switched on in slice 5a.** The proof
  and the tests hold (results below). Under (c), isolation will no longer decide R4/R5;
  it still decides under (a) and (b). It is switched on in slice 5a, whose verify changes
  need the same Spark gate (D3.5: every Spark file that imports `streaming.oracle` or
  `streaming.verify_manifest`), so the switch and those changes are gated together. Until
  slice 5a lands, verify keeps isolation deciding everywhere (the default of
  `oracle.verdicts`); `isolation_decides_under_c=False` is the C6 rule, used only by the
  tests. On the five live runs S2.1-S2.5 it would have changed no verdict (recomputed
  from their saved verify JSON with `oracle.verdicts`). Switched on by commit 25 (D4.4).
- **Tests.** Unit: `tests/unit/test_oracle_labels.py` (each condition alone, the exact
  boundaries: own_max == min_t + W fails (b), a wait == W fails (c); the clock check; a
  missing Kafka time or batch start; verdict order; the C6 switch). Spark:
  `tests/spark/test_verify_labels.py` (lakes built by the real `process_batch`, its clock
  scripted per batch): a kept-up lake judged under (c) and PASS; R2 with R5 under (c); the
  watermark ahead of time (R4 + R5 FAIL, R6 quiet); C6 cases 1-3; the smoke-4 shape, long
  (span 80 s: not checkable, R4 = R5 = 3 REPORTED) and short (span 50 s: (b), PASS).
  `tests/spark/test_verify_oracle.py`: its lake is the "may not hold" shape (3 batches, own
  span 140 s, processed weeks later), so its baseline and the R4/R5 tampers now expect
  "not checkable: labels may not hold" with the counts; the R4/R5 FAIL cases moved to the
  kept-up lake.
- **Tradeoffs and limits:**
  - fewer judged runs where the labels are uncertain: a backfill run longer than W over
    several batches (`make demo`, the tiny config) is "not checkable", with its counts
    reported, never FAIL. That is the point: a FAIL there was a test bug, not data loss;
    R0-R3 and R7 still judge every row of it;
  - (c) reads the job's own clock (`processed_at`): one clock for the producer, Kafka and
    Spark is assumed (plan section 15, limit 10). The clock check catches a row whose
    Kafka time is after its batch started; it cannot catch a clock that is behind by less;
  - (b) and isolation use the same exact formula; equality is not enough (`<`, not `<=`);
  - the counts are now computed even when isolation or the labels fail (when the W check
    holds), so a report can show R4/R5 counts above 0 next to "not checkable".
- **Gate** (commit 16 `d3c97a3`, 2026-12-20): `make lint` exit 0; `make test-unit` exit 0,
  1065 passed; the 14 Spark files that import `streaming.oracle` or
  `streaming.verify_manifest` (D3.5, one container each) all PASS, 191 tests, among them
  `test_verify_labels` 14 passed and `test_verify_oracle` 25 passed; 0 OOM kills, 0 swap.
- **Landed (live runs S2.1-S2.5, 2026-12-20, HEAD `b0a665b`; evidence with each run's whole
  verify JSON):** every run exit 0, verify PASS, 0 missing, 0 duplicate rows, R6a-d PASS.
  `make smoke`: (a) and (b) held (1 batch, own margin 27.3 s), R4/R5 PASS.
  `make smoke-restart`: (a), PASS (own span over W: margin -43.0 s). `make smoke-late`: (c),
  26 batches, longest keep wait 52.2 s (7.8 s under W), 240 events, PASS.
  `make smoke-faults` inside_bronze: (a), PASS. `make demo` (1228 events, sent right after
  the others): (a) held, but not isolated (margin -2481 s), so R4/R5 "not checkable", counts
  1215 and 1215: the earlier runs had moved the watermark and the job routed 1215 events
  late, as R6a requires; all 1228 found. The several-batch demo case of D3.11 did not
  occur live; the smoke-4 Spark test covers it. Job peak 2.502 GiB, heap 1.197 GiB;
  0 OOM; the demo's verify container reached its 2 GiB limit and swapped 7.0 MiB (Phase 3
  saw 45 and 15 MiB, slices 4 and 5).

### D4.3 A stop during the job's start-up exits 0 (2026-12-20)
Plan `docs/plans/phase4-plan.md` section 8 (slice 4). It closes the known limit of the
WHAT_BROKE entry "A graceful stop right after a start exited 143" (Phase 3 slice 5).
- **Why.** The job installed its SIGTERM/SIGINT handlers only after both queries had
  started, 40-60 s after the process started. Until then Python's default for SIGTERM
  ended the process, so `docker stop` (`make spark-stop`) gave exit 143, not 0. On a lake
  that resumes nothing was written in that window, but a harness could not tell such a
  stop from a crash, and a fresh lake was never tested.
- **The fix** (`streaming/pipeline.py`):
  - the handlers are installed first, in `run()` (`start_and_supervise`), before the lease
    check. They only set a flag and log "stop requested" with the step in progress; Spark
    is never called from a handler (a Py4J call there could deadlock);
  - the flag is checked after each start-up step (`STEPS`): lease check, JVM start, bronze
    prepare, silver prepare, bronze query start. On a request the job logs "stop requested
    during start-up" (the step the request arrived in, the step after which it was
    honoured, the wait), stops the query that started, then `spark.stop()`, exit 0. A
    request while silver starts is seen by the supervise loop, as before (exit 0). (The
    check after the lease check, before any JVM, is mine; the plan named the other four.)
  - the step in progress finishes first: Python runs the handler in the main thread at once
    and the interrupted call then goes on (PEP 475). So a stop never cuts a guard or a table
    creation in half. Each step logs its time ("start-up step done"); the longest one must
    stay under `stop_grace_period: 60s`, or Docker kills the job (137), as before;
  - the module imports no pyspark when it loads (`SparkSteps` imports it step by step), so
    the handlers are in place about 0.1 s after Python starts (importing the module: 0.08-
    0.09 s on the laptop, 3 runs; pyspark alone takes longer), and the start-up sequence is
    unit-tested with fakes. `EXIT_REFUSED` (2) is defined here, the same value as
    `streaming.bronze`'s;
  - the risk of plan section 8 (Docker's init also signalling the JVM): after a stop
    request, an error that says the JVM went away (`Py4JNetworkError`, a refused or reset
    connection, a broken pipe, `JAVA_GATEWAY_EXITED`, also as the cause of another error)
    exits 0, with both logged (WARNING). Without a request it exits 1, as before; any other
    error exits 1 also after a request; a guard refusal exits 2 also after a request;
  - small changes on the way: "failed to start" names the step; an error with an empty
    message no longer raises `IndexError` while it is logged; clean-up after a failed start
    never raises, so the exit code is the one decided (a refusal stays 2). The earlier
    handlers are put back when `run()` returns (the job exits right after; a Spark test that
    calls `run()` keeps its own).
- **Tests.** Unit `tests/unit/test_pipeline_stop.py`, 27 tests. Fake steps, real signals:
  `signal.raise_signal` runs the Python handler before it returns, so a signal raised inside
  a fake step arrives while the step runs, like `docker stop`'s SIGTERM during a Py4J call.
  - SIGTERM and SIGINT in each of the five steps: exit 0, the step finished, no later step,
    the started query stopped, the JVM stopped only if it was started, never supervised;
  - during silver's start: the supervise loop stops both queries, exit 0;
  - the normal path: a stop after start-up exits 0; a failed query exits 1;
  - a held lease refuses with 2 before the JVM; a guard refusal exits 2 (also after a
    request); the JVM-gone rule (three errors exit 0; without a request 1; another error
    after a request 1); the handlers are in place at the lease check and put back after;
  - the module loads without pyspark, py4j or delta.
  - With the install switched off (a scratch check), SIGINT raises `KeyboardInterrupt` and
    SIGTERM ends the test process with 143: the tests depend on the early install.
- **Harness** `make smoke-stop` (`e2e/smoke_stop.py`, unit tests
  `tests/unit/test_smoke_stop.py`):
  - **live sweep:** on an idle lake (Kafka, bronze and silver caught up, P == C == T), start
    the job and stop it with `docker compose stop` (what `make spark-stop` runs) 2, 5, 10,
    15, 20, 30, 40 and 50 s after its container started. After each: exit 0, no OOM kill,
    "stop requested" logged, no refusal, and the same silver P, C, T, bronze checkpoint and
    version of each of the 10 tables. It stops at the first stop that fails;
  - **`--fresh`:** `docker-compose.scratch.yml` (test only, never loaded by default) points
    every path of the job to `/data/scratch/p4-stop/` (the derived paths follow: dead letter,
    resolutions, replays, the writer lease; pinned by a test). It must not exist yet. Stops
    at 5, 20 and 40 s, then one start stopped right after both "query started" lines (that
    start reads the topic from its earliest retained offset). After each: exit 0, no
    refusal (so each start accepted what the stop before it left), the live lake unchanged;
  - REPORTED per stop: when it was sent and seen, the step it landed in, each step's time,
    how long the stop took; evidence `data/e2e/smoke_stop_<UTC>[_fresh].json`, with the
    job's log;
  - `make faults-config-check` now also counts `/data/scratch` in the default config
    (must print 0).
- **Tradeoffs and limits:**
  - a stop waits for the step in progress, so the longest step bounds how long a stop
    takes (REPORTED below);
  - a small window remains before the handlers: Python's own start and this module's
    imports (about 0.1 s); a signal there still exits 143;
  - "the JVM went away" is judged from error names and one error class; a JVM that dies
    for another reason right after a stop request would also exit 0 (an OOM kill of the
    container is still 137 and seen by Docker);
  - the JVM-gone case is a guess at a risk (plan section 8); whether Docker's init signals
    the JVM at all is shown by the live sweep (below).
- **Gate.** Commit 21 `8e642f7` (the fix and its tests): `make lint` exit 0;
  `make test-unit` exit 0, 1093 passed; the 3 Spark files that import `streaming.pipeline`
  (D3.5, one container each): `test_silver_stream` 7 passed (anon peak 2.485 GiB),
  `test_late_routing` 27 passed (3.692 GiB of 4 GiB, REPORTED), `test_maintenance` 9
  passed (2.363 GiB); 0 OOM kills, 0 swap. Among them are the tests that run the real
  `python -m streaming.pipeline` (refusals, exit 2) and `run()` with a held lease. Commit 22
  `4eecb4a` (the harness): lint exit 0; unit exit 0, 1108 passed; `make faults-config-check`
  prints 0; no Spark file imports `e2e.smoke_stop`.
- **Landed (live runs S4.1-S4.3, 2026-12-20, HEAD `99c6d1c`; evidence
  `data/e2e/smoke_stop_20261220T193616Z.json` and `smoke_stop_20261220T194638Z_fresh.json`,
  each with the job's log):**
  - S4.1 `make smoke-stop` (live lake idle, silver P = C = T = 345): PASS in 273.5 s. All 8
    stops exit 0 with "stop requested" logged; the 10 tables' versions, silver P/C/T and
    bronze's checkpoint did not move. Where each landed (and how long the stop took): 2 s
    and 5 s in JVM start (10.4 s, 5.0 s); 10, 15 and 20 s in bronze prepare (15.7 s, 17.4 s,
    9.0 s; the 20 s stop went out at 23.6 s); 30 s in silver prepare (14.2 s); 40 and 50 s
    after both queries had started (2.2 s, 1.5 s). Step times: JVM start 8.1-13.3 s, bronze
    prepare 13.7-21.9 s, silver prepare 13.0-14.7 s, each query start under 0.7 s. The
    longest stop, 17.4 s, is well under the 60 s grace.
  - S4.2 `make smoke` right after: PASS, 14 of 14 events, R4/R5 PASS (labels (a) and (b),
    isolated); job peak 1.564 GiB, heap 0.529 GiB, GC 0.3 %. Then `make spark-stop`: exit 0,
    no OOM kill. The verify container reached its 2 GiB limit and swapped 23.7 MiB
    (REPORTED, as in D4.2's runs).
  - S4.3 `make smoke-stop E2E_ARGS="--fresh"`: PASS in 145.1 s. Stops at 5 s (JVM start,
    5.8 s), 20 s (bronze prepare, 5.5 s), 40 s (both queries started, 5.4 s) and right after
    both "query started" lines (seen at 38.8 s, 2.5 s): exit 0, no refusal, the live lake
    unchanged. In the scratch lake every job table is at version 0 (created) with 0 rows in
    bronze, silver and late; it stays in `data/scratch/p4-stop/` until the owner OKs its
    deletion. The next `make spark-up` recreates the job from `docker-compose.yml`.
  - Docker's init and the JVM: in all 12 stops the JVM-gone rule never fired (no "stop
    requested during start-up, and ..." record); each stop ended by the planned path. So
    no sign that `init: true` signals the JVM; the rule stays as a unit-tested guard.
  - 0 OOM kills, 0 swap in the job; job peaks 1.234 GiB (S4.1) and 1.155 GiB (S4.3).

### D4.4 Duplicates, shuffle and bad copies in the simulator: manifest v5 (2026-12-20)
Plan `docs/plans/phase4-plan.md` section 9 (slice 5a).
- **Why.** Core goal 1 asks for correctness with duplicates and late, out-of-order events,
  proved by automated tests. Until now a duplicate only came from `make smoke-dupes` (the
  whole run sent again with the same seed), the send order was always the planned one, and
  D3.1's "bad copy and valid copy of one id" had Spark tests only. Phase 4's chaos runs
  (slice 5b) need all three from the simulator, with the truth in the manifest.
- **Rules kept.** What an event is never changes, only when it is sent (D1.17). Each new
  choice is decided per `event_id` with its own salt (`sha256(seed:tag:event_id)`, tags
  `shuffle`, `dup`, `badcopy`), so none of them moves an id, a lateness choice or a v4
  bad-data choice, and raising a fraction only adds choices. The seed 42/7 id pins hold.
- **The simulator** (`simulator/schedule.py`, `corrupt.py`, `config.py`, `main.py`,
  `producer.py`, `sender.py`):
  - **shuffle** (`shuffle_window_s`): each event is sent `u × window` later than planned
    (`PlannedSend.shuffle_ms`). Its event_time never moves, it is never sent before it, and
    none moves more than the window; two events planned closer than the window may swap.
    Realtime: the window must be at most 0.1 W (config validation), so every label holds.
    Backfill: any window (condition (b) covers any order);
  - **duplicates** (`dup_fraction`): an exact byte copy, sent again later: realtime within
    0 to 0.5 W after the original's send time; backfill anywhere later in the send order
    (`u × the time left to the last original send`). Expect 2 bronze rows (2 offsets), 1
    silver or late row;
  - **bad copies** (`bad_copy_fraction`, `bad_copy_order` = `bad_first` | `valid_first`):
    an extra message with the same `event_id` and one keyed hard-rule fault, from the event
    after retime: `bad_patch`, `bad_team`, `negative_gold`, `schema_v99` or `unknown_type`
    (none touches event_time). `corrupt.bad_copy_run` refuses a copy that is not a DLQ
    rejection keyed by id. It is sent at the original's send time, just before
    (`bad_first`) or just after (`valid_first`) it;
  - an event gets at most one extra message, and the run's v4 bad events get none.
    `stream_lag_ms` ignores bad copies (the job rejects them, so they never move its
    watermark);
  - the producer tracks copies apart from the original sends (`copies_delivered`,
    `copies_failed`, `copy_offsets`); every acknowledged message, copy or not, is in the
    run's Kafka offset ranges. A failed copy fails the run (exit 1), like a failed event.
- **Manifest v5** (`simulator/manifest.py`, `common/manifest_reader.py`):
  - `totals.messages_delivered`: every acknowledged message, copies included. The ids, the
    `events_delivered` count and the checksum stay the unique logical ids;
  - `duplicates` (settings, copies planned and delivered, the delivered copies' ids),
    `shuffle` (window, originals moved in the send order, largest delay added) and
    `bad_copies` (settings, counts per reason, one entry per delivered copy: fault,
    expected reason, order, the DLQ key it must give, exact Kafka partition and offset).
    Each is null when off. The lists are capped at 100,000 (else null, with a reason);
  - the reader accepts v1-v5 and checks: messages == events + copies delivered, listed ids
    delivered and listed once, offsets unique, `by_reason` and the list agree, each entry's
    order and DLQ key fit the section's order, a bad copy is never a v4 bad event.
- **Verify** (`streaming/verify_manifest.py`, `oracle_dlq.py`, `oracle.py`):
  - **R0 v5:** the run's bronze rows == `messages_delivered`. The run's rows are the bronze
    rows inside the manifest's offset ranges that carry one of its ids, plus its bad messages
    found by offset; a foreign row inside a range does not count. Duplicate rows up to the
    manifest's copies do not fail `--fail-on-duplicates`; beyond them they do, as before;
  - R1-R3 unchanged, on the unique ids;
  - R10a and R10b leave out the bad copies' keys (`id:<event_id>`); R10c judges them: a
    `bad_first` copy must have its keyed DLQ row with the expected reason; a `valid_first`
    copy must have none (the job counts it as `rejected_dup_of_accepted`). A row there is a
    FAIL (`unexpected`);
  - a run with bad copies is a bad-data run for R4/R5 ("not checkable"), as v4 bad data;
  - R11 stays "not checkable" when an id has more than one bronze copy;
  - verify refuses (exit 2) a manifest whose bad-copy list was left out;
  - **C6 is on** (D4.2, the owner's decision of 2026-12-20): verify passes
    `isolation_decides_under_c=False` (`ISOLATION_DECIDES_UNDER_C`) at both of its
    `oracle.verdicts` calls. The oracle's default stays the rule before C6, which the labels
    tests keep beside it; their `both()` now also checks verify's stored verdicts are C6's.
- **End to end:** `make smoke-mixed` (`e2e.orchestrator --mode mixed`,
  `simulator/config.mixed.yaml`): the smoke's short backfill timeline (span at most 48 s <
  W) with `dup_fraction` 0.3 and a 5 s shuffle; the seed is epoch ms, as in the plain smoke
  (seeds 42-61 average 12.9 events and 3.9 copies). The SUMMARY
  adds the messages, the copies and what the shuffle moved; its R0 also fails when the run's
  rows differ from the messages.
- **Tradeoffs and limits:**
  - a `bad_first` copy is not arranged in a single-phase run: both copies can land in one
    silver batch, where in-batch dedupe keeps the valid copy and no DLQ row is written
    (R10c would say missing). So smoke-mixed sends no bad copies; slice 5b's two-phase send
    puts the bad copy in an earlier batch. There, before any resolution, the valid copy is
    stranded (D3.1): the Spark test shows R2 and R14 FAIL while R10a-c PASS;
  - R0 counts rows by the run's own offset ranges: a re-send of the run under the same ids
    (smoke-dupes' second send) is a run of its own with its own ranges;
  - two real v4 manifests were added as fixtures (S4.2's `make smoke` and a 12-event
    bad-data run), so v4 keeps tests on real files; `tests/fixtures/bad_run.json` was
    regenerated by its builder (v5 fields only: same seed, messages and bad events).
- **Tests.** Unit `tests/unit/test_mix_v5.py` (48): determinism, fractions, ids and lateness
  unchanged, shuffle within its window, copies' bytes and places, bad copies keyed and
  excluded from v4 bad events, config and CLI, the simulator run end to end with a fake
  producer (and a failed copy: exit 1), the tracker, the v5 round trip, cap and 15 reader
  refusals, R10c's bad-copy part, R4/R5 not checkable with bad copies, C6 at both calls,
  the orchestrator's R0 and SUMMARY, smoke-mixed's config and size. The v4 version pins of
  six unit files moved to 5. Spark: `test_verify_manifest` (v5 R0: copies expected, a
  missing copy, duplicates beyond the copies; S4.2's real v4 file; the refusal),
  `test_dlq_verify` (valid_first: no DLQ row, and a tampered row fails R10c; bad_first in
  an earlier batch: R2 and R14, R10a-c PASS, a wrong reason fails R10c), `test_verify_labels`
  (verify's stored verdicts are C6's).
- **Gate.** Commit 25 `e693842`: `make lint` exit 0; `make test-unit` exit 0, 1159 passed;
  the Spark gate (D3.5: every Spark file that imports a changed module, directly or not; one
  container each) ran 16 files, all PASS: `test_verify_manifest` 21, `test_dlq_verify` 4,
  `test_verify_labels` 14, `test_verify_oracle` 25, `test_dlq_oracle` 31, `test_dlq` 10,
  `test_dlq_recovery` 7, `test_gold_oracle` 8, `test_gold` 16, `test_late_routing` 27,
  `test_silver_stream` 7, `test_slice6_pins` 7, `test_recorded_cut_reads` 3,
  `test_phase4_log_pins` 10, `test_replay` 16, `test_maintenance` 9; 0 OOM kills, 0 swap.
  The largest test-container peak was 3.722 GiB of 4 GiB (`test_late_routing`, REPORTED;
  3.658 GiB at commit 16).
- **Landed (live run S5a.1, 2026-12-20, HEAD `f3d193c`; evidence
  `manifests/run_20261220T233733Z_seed1797809849705.json` and its verify JSON report):**
  - `make smoke-mixed`: PASS in 313 s, exit 0. Seed 1797809849705: 13 events, 2 duplicate
    copies, 15 messages delivered (manifest v5); the shuffle moved 2 originals in the send
    order, by at most 4.97 s (window 5 s).
  - R0 PASS: the run's bronze rows (15) == messages delivered (15); its 2 duplicate rows are
    the manifest's 2 copies. Silver: 13 of 13 ids, 0 in late, 0 duplicate rows in silver or
    late, 0 ids in both. The one silver batch (347) took 15 rows in and inserted 13.
  - With C6 on: R4 and R5 PASS under label (a), isolated; R6a-d, R8, R9, R10a-d, R12 and R14
    PASS (0 stranded ids); R11 not checkable (2 ids have two bronze copies), as above.
  - Job peak 1.415 GiB, heap 0.458 GiB, GC 0.4 %; 0 OOM kills and 0 swap in every container
    (the verify container peaked at 1.701 GiB of 2 GiB). Then `make spark-stop`: exit 0.
  - The job ran from `docker-compose.yml` with the image `make e2e-images` rebuilt (its 33
    `.py` files under `common/` and `streaming/` match HEAD); the rows landed in the live
    lake, and the scratch lake `data/scratch/p4-stop/` was not touched.
  - Not shown by this run: both copies came in the same bronze and silver batch, so the
    in-batch dedupe removed them. A copy in a later batch (insert-if-absent MERGE) is shown
    by `make smoke-dupes` and the Spark tests. No bad copies (slice 5b).

### D4.5 A valid copy resolves the open DLQ entry: D3.1's repair (2026-12-21)
Plan `docs/plans/phase4-plan.md` section 10 (slice 5b).
- **Why.** D3.1: until now the first decision for an id was final, so a valid copy that
  arrived after a bad copy of the same `event_id` was counted (`dup_of_dlq`,
  `late_dup_of_dlq`) and never inserted. The valid event stayed only in bronze, and R14
  failed loudly. Slice 5a made the case reproducible (bad copies, `bad_first`); this slice
  repairs it.
- **The step** (`streaming/silver.py`, `write_resolutions`). The write order per batch is now
  DLQ -> late -> silver -> **resolutions** -> the cut -> the control row -> `commits/N`.
  - The valid copy goes to silver or late like any other row, by its own batch's watermark
    (R6 unchanged). The in-batch dedupe already prefers a valid copy, and nothing is
    classified against D_open any more: `read_d_open` and `_in_dlq` are gone.
  - After the data writes, the step reads D_open (keyed DLQ rows with no resolution). Then
    it takes **batch N's own rows** from silver and late: `silver_query_id` and
    `silver_batch_id` equal to this batch's, and `origin IS NULL` (stream rows only). The
    ids that are still open get one resolution each: `resolved_by = 'valid_copy'`,
    `replay_id` NULL, `resolved_to` = the table that holds the row,
    `resolved_query_id` / `resolved_batch_id` = this batch, `rules_version_used` = the
    batch's rules version, `resolved_at` = the batch's start. The write is
    insert-if-absent on `dlq_key` (anti-join with the present keys, then the MERGE with an
    exact expected count).
  - **Never from what this attempt inserted.** The ids come from the tables, so a re-run
    after a kill between the silver write and this step still writes them (its own
    inserts are 0 there). After a kill behind the step, the entries are no longer open and
    nothing is written. The Spark tests kill the batch after each write, for a silver and
    a late valid copy, and assert one resolution in the end, written by whichever attempt
    reached the step.
  - Cost: the step first intersects the plan's accepted ids with D_open (a superset of the
    answer). A batch with none reads no table and commits nothing, so a batch with no valid
    copy pays only the D_open read that `read_d_open` used to do (`d_open_read_ms` now
    times it here).
  - A keyless entry (keyed by offset) is never in D_open, so a valid copy never resolves
    it. An open id that is accepted but has no stream row of batch N is a state the
    stream does not make. It means the id was accepted before, or is held by a replay row.
    It is left open and logged as a WARNING. R9 reports that state.
  - **No schema change.** The resolutions table has had every column since Phase 3
    slice 3, and its comment already named `valid_copy`. No control-row column was
    added: the step's counts go to the batch log (`valid_copy_open_accepted`,
    `valid_copy_resolutions`, `..._inserted_this_attempt`, `resolutions_ms`).
    `dup_of_dlq` and `late_dup_of_dlq` stay in the control row (R8's equations and R14 read
    them) and are now always 0.
- **Replay** is unchanged. It selects D_open at its own before-cut, so an entry a valid copy
  resolved is never selected (Spark test). Replay needs the job quiescent (P == C == T)
  plus the writer lease, so the stream and a replay never interleave. A replay row keeps
  its DLQ entry's batch id, which is why the step reads stream rows only.
- **R15** (verify, `oracle_dlq.r15_check`, `verify_manifest.r15_section`), for a v5 run
  with bad copies:
  - each `bad_first` id has exactly one row in S ∪ L, its DLQ entry, and exactly one
    resolution: `valid_copy`, no replay id, `resolved_to` = the row's table, and the
    resolving (query, batch) = the row's;
  - each `valid_first` id has one row and no resolution;
  - no `valid_copy` resolution exists for a run id that is not listed as `bad_first`;
  - lake-wide, on every run: each `valid_copy` resolution has key `id:<event_id>`, no
    replay id, a resolving batch, its keyed DLQ row, and exactly one stream row in the
    table it names, from that batch.
  A run without bad copies gets "not checkable" (with the lake-wide count), unless the
  lake part fails. That a `valid_first` copy was counted in `rejected_dup_of_accepted` is
  checked by `make smoke-validcopy`, which knows the batches: verify cannot tie a rejected
  copy's bronze row to a silver batch. R14 stays as the detector, and must PASS.
- **The two-phase send** (`simulator/main.py --two-phase`, `schedule.two_phase`). It is a
  CLI flag only, not a config field, so the manifest is unchanged. Phase 1 sends the first
  message of every pair: the bad copies (`bad_first`) or the paired originals
  (`valid_first`). The run flushes, prints one `PHASE1 {json}` line (messages, ids,
  unacknowledged) and waits for one line on stdin. On `go` it sends the rest. Any other
  answer, or end of input, ends the run as interrupted (exit 130, manifest written).
  The flag is refused without bad copies, in realtime pace, and with `--dry-run`.
  `e2e/gated_send.py` drives it through `docker compose run -T` (stdin passes through:
  probed with the local simulator image, no Kafka write).
- **End to end.**
  - `make smoke-validcopy` (`e2e/smoke_validcopy.py`, `simulator/config.validcopy.yaml`:
    3 matches of 20-30 s, about half of the events with a bad copy, span at most 53 s < W)
    runs V1 `bad_first`, then V2 `valid_first`. Each run is sent in two phases with the job
    running. Before phase 2 the harness checks that the job decided every first message by
    batch B1. After phase 2 it checks:
    - V1: each copy's DLQ row is from a batch <= B1, and its valid row and its one
      `valid_copy` resolution are from the same batch > B1;
    - V2: the copies are `rejected_dup_of_accepted` in the batches after B1, with no DLQ
      row and no resolution;
    - verify: R0, R1-R3, R8, R9, R10a-c, R14 and R15 PASS.
  - `make smoke-faults E2E_ARGS="--point after_resolutions"` (new point) and
    `"--point after_silver --pair"` add P: a tiny run 30 minutes old in which every event
    has a `bad_first` copy. Its bad copies are sent with the job running and
    dead-lettered, and its valid copies are released while the job is down, so batch N
    holds them (late, like B). While down: after_silver has no resolution of batch N yet;
    after_resolutions has one per P id. After the restart: exactly one per P id from batch
    N, `resolved_to` late, and the resolutions version moved by one commit (after_silver,
    the re-run) or none (after_resolutions). The control row records the version it reads.
    Verify P: all late, R14 and R15 PASS.
  - The fault point fires only when this attempt inserted at least one resolution; its
    marker records how many.
- **Measuring.** `bench/cgroup_sampler.py` also reads `file` (the page cache) from
  `memory.stat`, with the anon / file split at the highest `memory.current`: Kafka's memory
  is reported in two parts, since page cache can be reclaimed and anon cannot.
  `bench/smoke_measure.py --save-output` keeps a target's whole output.
- **Tradeoffs and limits:**
  - the step reads silver (pruned to the batch's on-time dates) and late only when the
    batch has an accepted id that is open; with no bad copies that never happens;
  - the WARNING case (an open id accepted before) is reported, not repaired: the stream
    cannot tell which copy is right, and R9 fails on it;
  - smoke-faults' P resolves to late only; `resolved_to = silver` is shown by
    smoke-validcopy V1 and the Spark tests.
- **Tests.**
  - Unit: `tests/unit/test_validcopy.py` (46): the split, the gated run with a fake
    producer, the stdin gate, the handshake with a real child process, the config's span,
    the fault point, the harness's checks, R15's pure check, and the write order pinned
    from the source. The fault tests in `test_faults.py` now expect the marker's new
    field.
  - Unit, after S5b.2's first try: `tests/unit/test_pair_send_order.py` (7) plays the whole
    send order of the pair against a fake broker and checks every run's contiguity.
  - Spark: `test_valid_copy.py` (11): the three orders, a late valid copy with a kill
    after each write, the open ids left alone, a replay after a resolution, and verify on
    v5 bad_first (late) and valid_first.
  - Spark tests changed from "stranded" to "resolved": `test_dlq`, `test_dlq_recovery` (a
    resolutions crash point), `test_dlq_verify`, and `test_dlq_oracle` (the R14 tamper now
    builds a pre-5b lake by hand: R14 still fails on it).
  - `test_gold` follows the new signatures.
- **Gate.** Commit 28 `911c10a`: `make lint` exit 0; `make test-unit` exit 0, 1207 passed;
  the Spark gate (D3.5: every Spark file that imports a changed module, directly or not; one
  container each) ran 19 files, all PASS: `test_valid_copy` 11, `test_dlq` 10,
  `test_dlq_recovery` 8, `test_dlq_verify` 4, `test_dlq_oracle` 31, `test_gold` 16,
  `test_verify_manifest` 21, `test_verify_labels` 14, `test_verify_oracle` 25,
  `test_gold_oracle` 8, `test_late_routing` 27, `test_silver` 12, `test_silver_stream` 7,
  `test_slice6_pins` 7, `test_recorded_cut_reads` 3, `test_phase4_log_pins` 10,
  `test_replay` 16, `test_maintenance` 9, `test_log_protect_op` 1; 0 OOM kills, 0 swap. The
  largest test-container peak was 3.680 GiB of 4 GiB (`test_late_routing`, REPORTED;
  3.722 GiB at commit 25).
- **Harness fix after S5b.2's first try** (commit 29b `7301af1`, WHAT_BROKE). The first
  `--point after_silver --pair` stopped before its kill: P's second phase came after B, C and
  A', so P's offsets were not contiguous. P's valid copies now go right after the stop,
  before any other send. The check is unchanged and batch N holds the same messages. Gate:
  `make lint` exit 0; `make test-unit` exit 0, 1214 passed; no Spark test imports the file.
- **The early exit cannot skip a re-run.** The step looks up only the plan's accepted ids that
  are open. Those ids come from the batch's own bronze rows (`plan_batch` reads no silver or
  late row), so they are the same on a re-run, whatever the killed attempt inserted. Shown by
  `test_dlq_recovery.py::test_any_crash_point_then_rerun_equals_a_crash_free_run[silver write]`:
  the re-run inserts 0 rows and must still make exactly one resolutions commit.
- **Landed (live runs S5b.1 at `55eb551`, S5b.2-S5b.5 at `7301af1`, 2026-12-21):**
  - **S5b.1** `make smoke-validcopy`: PASS (767 s). V1 `bad_first`: 20 events, 10 bad copies
    dead-lettered by batch 348, 10 valid copies accepted into silver by batch 349 with 10
    resolutions. V2 `valid_first`: 17 events, 8 bad copies counted as
    `rejected_dup_of_accepted`, 0 resolutions.
  - **S5b.2** kill between silver and resolutions: PASS (1391 s). Batch 357 was killed (exit
    137) with P's 14 valid copies in late and 0 resolutions. The re-run inserted 0 data rows
    and wrote the 14 resolutions in one commit (version 12 -> 13).
  - **S5b.3** kill between resolutions and the control row: PASS (1380 s). Batch 360 was
    killed with the 14 resolutions written. The re-run wrote none (version 14 -> 14).
  - In both: one control row for the batch, the expected row counts in every table, 0 orphan
    files with rows, P all in late, R14 and R15 PASS.
  - **S5b.4** `make smoke-replay`: PASS (1029 s) on a lake with 50 `valid_copy` resolutions: 31
    of 44 selected entries replayed, R12 PASS.
  - **S5b.5** `make gold` (run 15) and `make verify LAYER=gold`: PASS. The sampled
    `make verify LAYER=all VERIFY_ARGS="--gold --all-replays"`: PASS in 732 s over 10 replays
    and 15 gold runs. **It filled its 2 GiB limit** (anon 1.980 GiB) and swapped 23 MiB, with
    no OOM kill (REPORTED; S2.5 swapped 7.0 MiB).
  - Job: at most 1.919 GiB (S5b.3), heap at most 0.656 GiB. Kafka: at most 0.919 GiB of 1 GiB
    sampled, of which anon 0.579 and file cache 0.326. 0 OOM kills in every container.
  - Afterwards the lake has 408 resolutions for 408 keys: 358 by replays, 50 by valid copies
    (10 to silver, 40 to late). `make spark-stop`: exit 0.
- **After S5b.5 (owner, 2026-12-21): verify's container limit goes 2 -> 2.5 GiB**
  (`SPARK_TOOLS_MEM_LIMIT`, default 2560m). This replaces D3.8's Q1 A (2g).
  - Why: the final gate runs this same verify over an even longer history. At 2 GiB it fits
    only by swapping, and an OOM kill there is a STOP (D4.0, rule 5).
  - verify's heap stays 1g: the extra 0.5 GiB is room for native memory.
  - Budget: Kafka 1 + job 3 + verify 2.5 = 6.5 GiB of limits, exactly the laptop's line, so
    there is no room for a third Spark container beside them.
  - Whether 2.5 GiB holds, and what fills verify's non-heap memory, is measured in slice 6
    (NMT on verify's JVM during one full audit).

### D4.6 Native Memory Tracking: where Spark's memory outside the heap goes (2026-12-21)
Plan `docs/plans/phase4-plan.md` section 11 (slice 6); the owner's answer to slice 5b (0c).
- **Why.** Three measurements ended in "native memory, cause not known": a test JVM's 485-700 MB
  that no JVM counter covers (D3.5), the job's step after the warm-up (WHAT_BROKE, Phase 3
  slice 3), and verify filling its 2 GiB limit (D4.5). The long chaos runs of slices 7-8 should
  not start without knowing what grows.
- **Words.** The *heap* is where Java objects live (`-Xmx` caps it). *Native memory* is
  everything else the process holds: class metadata (metaspace), thread stacks, compiled code,
  the garbage collector's own tables, buffers. *NMT* (Native Memory Tracking) is the JVM's
  own count of it, by category. *Anon* is a container's memory that is not file cache.
- **The option.** `SPARK_NMT=summary` (`make <target> NMT=1`) puts
  `-XX:NativeMemoryTracking=summary` on the JVM's command line, through
  `spark.driver.extraJavaOptions` (`streaming/config.py`, `streaming/spark_session.py`; the
  Spark tests' own session too). It is **off by default**, and any other value is refused.
  - Compose passes it to `spark` and `spark-tools`. `NMT=1` must be on **every** command of a
    sequence: without it, `up -d` sees another setting and recreates the job's container.
  - Only `summary`: `detail` also keeps call sites and costs more.
- **The sampler** (`e2e/nmt.py`) makes one `docker exec` per container every 30 s, in this
  order: the cgroup's anon; threads and RssAnon of each java and python process; a JVM's
  biggest thread groups by name; then `jcmd VM.native_memory summary` for each JVM with NMT.
  - `rest = anon - NMT committed (every JVM) - Python's RssAnon`: what no counter covers. It
    can be negative (committed memory that was never touched), and there is no rest unless
    every JVM of the container was read.
  - jcmd is a JVM of its own (about 20 MB for 0.4 s, probed). It starts after anon is read, so
    a reading never counts it, but the container's peak can.
  - jcmd attaches with SIGQUIT, which would end a JVM that has no handler for it yet. The
    script reads the handler mask in /proc first and skips such a JVM. This matters for
    slice 7, which kills and restarts the job all the time.
  - The parser refuses a summary whose categories do not add up to its total, so a category it
    does not know cannot go missing silently.
  - It runs beside the memory samplers of `bench/smoke_measure.py`, smoke-late and
    smoke-faults. Without NMT it still reports threads and RssAnon.
- **Rule fixed before the measurement** (plan section 11): NMT stays on for slices 7-8 if the
  job's memory lines hold with it and its own category is at most 50 MB committed (read as
  50,000,000 bytes, the stricter reading). Otherwise it is off, and that is REPORTED.
- **Gate of commit 32 (`a68b993`, 2026-12-21): PASS.** `make lint` exit 0; `make test-unit` exit 0
  (1244 passed). All 26 Spark test files, because the tests' shared `conftest.py` changed: one
  container each, 4 GiB limit, NMT off, 292 tests passed, 0 OOM kills, 0 swap, 3 h 25 min.
  - Highest anon peaks: test_late_routing 3.769 GiB, test_dlq_recovery 3.129, test_valid_copy
    3.104, test_verify_labels 3.088, test_dlq_oracle 3.080, test_verify_oracle 3.079. Every
    other file stayed under 3 GiB.
- **Landed (live, 2026-12-21, NMT on throughout): every run PASS**, no memory line crossed, 0 OOM
  kills, 0 swap.
  - **S6.1** 5 x `make smoke` on one Spark start, then `make smoke-late`, then `make spark-stop`
    (exit 0). Job peaks (docker stats): 1.241, 1.488, 1.538, 1.598, 1.690 GiB, then 2.537 in
    smoke-late (line 2.8). Growth after the warm-up: +0.060 (3 -> 4) and **+0.092 (4 -> 5), just
    under the 0.1 line**. Heap at most 1.184 GiB, GC at most 0.48 %.
  - **S6.3** the full audit (`LAYER=all --gold --all-replays`, 10 replays, 15 gold runs): PASS in
    678 s. **Verify's 2.5 GiB limit holds:** peak 2.202 GiB, 0 swap (S5b.5 filled 2 GiB and
    swapped 23 MiB on the same 10 replays and 15 gold runs).
  - **S6.2** `test_late_routing` with NMT: 27 passed, anon 3.732 GiB of 4 (3.769 without NMT).
- **Where the memory goes** (MiB, at each run's highest reading):

  | | Job, smoke 1 | Job, smoke 5 | Job, smoke-late | Verify, audit | Test JVMs |
  |---|---|---|---|---|---|
  | Anon | 1242 | 1705 | 2560 | 2206 | 3804 |
  | Java heap (committed) | 472 | 686 | 1324 | 1010 | 2266 |
  | Counted by NMT outside the heap | 491 | 563 | 712 | 528 | 988 |
  | Python | 112 | 112 | 113 | 162 | 153 |
  | Rest: no counter covers it | 166 | 344 | 411 | 506 | 396 |

  - Outside the heap, the biggest categories in smoke-late are metaspace 253, code 157, GC 106
    and thread stacks 52.
  - The rest is inside the java process: java's own RssAnon minus NMT's total gives nearly the
    same number. So it is memory native code takes without NMT seeing it. Which code is
    UNVERIFIED (candidates: compression libraries, and freed memory the C allocator keeps).
  - From smoke 1 to 5 the job grew 463 MiB: heap 214, rest 178 (most of it by smoke 3), other
    counted memory 72. **The 4 -> 5 step is mostly heap** (+74 of +90 MiB), which `-Xmx1536m` caps.
  - Threads: at most 581 in the job, about 90 once it is idle. They are pools that Spark fills
    and lets go; stacks cost at most 64 MiB.
  - The test container's peak is **two JVMs at once**: the start-up tests of `test_late_routing`
    run the real pipeline in a subprocess (about 500-640 MiB) beside the session's JVM.
- **NMT stays on for slices 7-8** (the rule above): the job's lines held, and NMT's own category
  was at most 21.9 MiB in the job, 16.2 in verify and 19.4 in the test JVM.
- **smoke-late against runs without NMT.** The plan's reference, the Phase 3 gate (2.417 GiB), was
  the lowest of four earlier runs: 2.417, 2.458, 2.491 (S2.3) and 2.556. With NMT: 2.537, inside
  that range. Against S2.3 it is +0.046 GiB (docker stats) or +0.061 (the cgroup's own peak, which
  has file cache: 2.502 -> 2.563). One run each, so this is not a measured cost of NMT.

### D4.7 Chaos rounds: the job is killed at seeded random moments (2026-12-21)
Plan `docs/plans/phase4-plan.md` section 12 (slice 7); the owner's additions are in 0c and 0d.
- **Why.** `make smoke-faults` (D2.6, D3.10, D4.5) kills the job at write boundaries that we
  chose. A bug between them, or one that needs several kills in a row, would not show. Here the
  moments are random, and each start has to clean up after the stop before it.
- **A round** (`e2e/chaos.py`, `make chaos E2E_ARGS="--round N"`): ten times start the job, wait,
  stop it. Then a last start until everything sent is through silver, a graceful stop, and the
  judging. Eight stops come 0-60 s after both queries logged "query started"; two come 1-40 s
  after the container's start, inside the start-up.

  | Round | Seed | Stops | Data sent meanwhile |
  |---|---|---|---|
  | R1 | 20261221 | 10 SIGKILL | realtime run: late events, 5 % duplicates, 5 s shuffle (247 messages, 8.9 min) |
  | R2 | 20261222 | 10 SIGKILL | a bad_first run whose valid copies go to silver, and 3 smoke-config runs |
  | R3 | 20261223 | 5 SIGTERM, 5 SIGKILL | as R1, another seed (242 messages, 8.7 min) |
  | R4 | 20261224 | 10 SIGKILL, all after "query started" | one backfill run at 0.4 messages/s; only by the coverage rule |

- **Random, but fixed before any round.** The seeds are the date and the three numbers after it,
  not chosen by trying. Every stop and every data seed follows from them, and
  `tests/chaos/test_chaos_plan.py` pins all four schedules. A round is never run twice: the
  harness refuses if a manifest with one of its data seeds exists.
  - Tradeoff: a kill's exact place still depends on the laptop's timing. So the harness reads
    where each stop landed, and does not claim that a seed reproduces it.
- **Where a stop landed** is read from what it left behind: start-up (not both "query started"
  lines), inside a silver batch (`offsets/N` without `commits/N`), inside a bronze batch, or idle.
  Both queries run at once, so one stop can count for silver and bronze. For a silver batch the
  last completed write comes from the tables' versions against the control row of batch N - 1.
- **Coverage rule, fixed before any round:** R1-R3 together need at least 5 stops inside a silver
  batch, 3 inside a bronze batch and 4 in start-up. If not, R4 runs once; no further round.
- **R2's sends** (four for ten stops) happen while the job is down, before the running stops whose
  drawn delay is nearest 18 s, the middle of the first silver batch after a restart. The sends
  are placed after the draw; the stops do not move.
- **The judge** (`e2e/chaos_judge.py`) uses two independent readers. A problem in either is a STOP.
  - verify's oracle for every run (R0-R12, R14, R15), and gold with R13. R4/R5 may be "not
    checkable" for a run whose events waited longer than the watermark during the restarts (D4.2).
    The last smoke-config run is the newest in event time, so there they can be judged.
  - A count without Spark, from the Delta logs: every delivered id exactly once in silver ∪ late,
    bronze rows == delivered messages, and no offset, id or batch twice in the whole lake.
  - Every start must be accepted, SIGKILL must give exit 137 without an OOM kill, SIGTERM exit 0.
    **143 is accepted, and reported, only before the stop handlers are in place** and with
    nothing written (owner, 0c).
  - `tests/chaos/` plants a lost event, duplicates and a refused restart in rounds that else PASS,
    and checks that each FAILs. A fake job drives all four rounds through the harness.
- **Restarts are `docker start`** of the same container, so its settings (NMT on) stay. Only a
  round's first start goes through Compose.
- **At the first problem the round halts:** the job is not started again and nothing is re-run.
- **Memory:** the lines of D2.5 (container 2.8 GiB, heap 1.6 GiB, GC 10 %) per start-to-stop
  segment. The growth line needs warm-up runs on one Spark start, so it does not apply here.
- **Landed (live rounds S7.1-S7.3 at `23e25a6`, 2026-12-21; the owner's answer is plan 0e):**
  - **S7.0** `make lake-backup BACKUP=pre-chaos`: `data/backup/20261221T203239Z-pre-chaos`,
    12,781 files, 87,337,291 bytes. An independent sha256 comparison found its 12,773 lake and
    checkpoint files equal to the live ones.

    | Round | Runs: ids found / expected, none twice | Verify | Gold | Time | Result |
    |---|---|---|---|---|---|
    | R1 | long run 236/236, smoke 13/13 | PASS × 2 | run 16, R13 PASS | 24.9 min | PASS |
    | R2 | pair 20/20, smoke 13/13, 14/14, 14/14 | PASS × 4 | run 17, R13 PASS | 30.7 min | PASS |
    | R3 | long run 227/227, smoke 14/14 | PASS × 2 | run 18, R13 PASS | 22.0 min | **FAIL**: halted on its last read |

  - **Round 3's evidence keeps FAIL** (owner, 0e). Its data checks all passed:
    - both runs verified PASS, with every id once and bronze rows equal to messages;
    - the lake had no duplicate offset, id or control row;
    - gold's R13 passed.

    Then the harness halted on its last read, the end-of-round table state
    (`ArrowInvalid('Parquet file size is 0 bytes')`). Two stops had left orphan files of 0
    bytes in the control table. The reader is fixed (commit 36, WHAT_BROKE). Round 3 was not
    run again, and the two files stay.
  - **Over all 30 stops:**
    - every SIGKILL exited 137 and every SIGTERM exited 0, with no early 143;
    - every restart was accepted;
    - no OOM kill and no swap;
    - at most 1.792 GiB job container, 0.700 GiB heap and 2.1 % GC.
  - **Coverage** (the rule fixed before the rounds): 16 stops inside a silver batch (5
    needed), 7 inside a bronze batch (3 needed), 6 in start-up (4 needed) and 8 idle. R4 was not
    needed.
  - **Every stop that came with a silver batch in flight** (P > C), its batch, and that batch's
    control rows at the end. Batches are of silver query `667ca428`.
    - **In flight before:** the batch was already in flight at the previous stop, so the start
      that this stop ended was re-running it. This is `rerun` in the evidence files; the
      slice 7 report's legend for it was wrong.
    - The column does not say what the next start did. Every batch a stop left in flight ran
      again at the next start, and the last column shows each one ended with exactly one
      control row.
    - Last write: the last completed write of that batch.

    | Stop | Signal | Landed | Last write | Batch | In flight before | Control rows at the end |
    |---|---|---|---|---|---|---|
    | 1.3 | KILL | silver batch | none | 391 | no | 1 |
    | 1.4 | KILL | silver + bronze batch | none | 391 | yes | 1 |
    | 1.5 | KILL | silver batch | none | 392 | no | 1 |
    | 1.6 | KILL | silver batch | late | 392 | yes | 1 |
    | 1.7 | KILL | silver batch | late | 392 | yes | 1 |
    | 1.8 | KILL | silver batch | late | 393 | no | 1 |
    | 2.5 | KILL | silver batch (the pair's 11 valid copies) | none | 396 | no | 1 |
    | 2.7 | KILL | silver batch | none | 397 | no | 1 |
    | 2.8 | KILL | start-up, 397 pending | none | 397 | yes | 1 |
    | 3.1 | TERM | silver batch | none | 400 | no | 1 |
    | 3.2 | TERM | silver batch | silver | 401 | no | 1 |
    | 3.3 | KILL | silver + bronze batch | silver | 401 | yes | 1 |
    | 3.4 | KILL | silver + bronze batch | silver | 401 | yes | 1 |
    | 3.5 | KILL | silver + bronze batch | none | 404 | no | 1 |
    | 3.6 | KILL | silver + bronze batch | none | 404 | yes | 1 |
    | 3.7 | TERM | silver + bronze batch | silver | 404 | yes | 1 |
    | 3.8 | KILL | silver + bronze batch | silver | 404 | yes | 1 |
    | 3.9 | TERM | start-up, 404 pending | silver | 404 | yes | 1 |
    | 3.10 | TERM | start-up, 404 pending | silver | 404 | yes | 1 |

    The other 11 stops had no silver batch in flight: 8 idle, and 3 in start-up (1.1, 1.2,
    2.4). Batch 404 was in flight at six stops in a row, and batch 401 at three.
  - **What R2 showed, and what it did not.** Stop 2.5 hit batch 396, which held the pair's 11
    valid copies, before its first write. After the restart, all 11 resolved to silver.
    - A crash *between silver and resolutions* was therefore not shown live for valid copies
      going to silver. That case is shown live only for valid copies going to late (S5b.2,
      D4.5).
    - For silver, it is shown only by the Spark test
      `test_dlq_recovery.py::test_any_crash_point_then_rerun_equals_a_crash_free_run[silver
      write]`, in which batch 2's valid copy of `d0` goes to silver.
  - **"Not checkable" (REPORTED):**
    - R4/R5 on the long runs: labels may not hold, the run spans several batches and more than
      the watermark;
    - R4/R5 on the pair: a bad-data run;
    - R4/R5 on R2's first two smoke runs: not isolated. Every last smoke run passed R4 and R5;
    - R11 on runs with copies;
    - R15 on runs without bad copies.
  - **Memory and NMT** (REPORTED; no line crossed):
    - verify and gold containers peaked at 1.05-2.18 GiB of 2.5;
    - Kafka sat at its 1 GiB limit through file cache, with anon 0.63-0.66 GiB.
    - At the job's highest anon (1468-1642 MiB):
      - NMT counted 1157-1370 MiB, of which heap 624-820;
      - Python held 54-112 MiB;
      - the rest was 199-218 MiB (at most 279 MiB in a round);
      - NMT's own cost was 18-19 MiB;
      - up to 478 Java threads.
  - **Left behind by the stops (REPORTED):**
    - silver: 1 orphan with 20 rows;
    - late: 1 orphan with 1 row, and 9 empty;
    - dlq: 1 empty;
    - control: the 2 unreadable 0-byte ones.

    Two stray Delta log temp files also stay, `late/_delta_log/.00000000000000000100.json.<id>.tmp`
    (R1) and `silver/_delta_log/.00000000000000000371.json.<id>.tmp` (R2). A kill landed inside
    a commit's temp-file write, and both logs still read.
  - **Times:**
    - after a start, "query started" came in 41-58 s, once in 106.75 s (cause UNVERIFIED);
    - the last start was at rest after 25.8-50.5 s.

### D4.8 Broker chaos: Kafka is stopped six times under load (2026-12-22)
Plan `docs/plans/phase4-plan.md` section 13 (slice 8); the owner's additions are in 0d and 0e.
- **Why.** Slice 7 stops the job; here its source goes away. Two promises are tested: a message
  Kafka acknowledged is never lost, and the job goes on (or is started again) without a lost or
  doubled event.
- **The round** (`e2e/chaos_broker.py`, `make chaos-broker`; round 5, seed 20261225, the next
  number after R4). Which three stops are SIGKILL, every delay and every down time come from the
  seed; `tests/chaos/test_chaos_broker.py` pins them.

  | Stop | How | When | Held down |
  |---|---|---|---|
  | 1 | SIGKILL | 50.54 s into the send, the job and the broker both working | 6.14 s |
  | 2 | `docker restart` | 45.54 s after both work again | |
  | 3 | SIGKILL | 30.19 s after both work again | 0.02 s |
  | 4 | SIGKILL | 2.25 s after bronze's "query started", a run unread | 8.16 s |
  | 5 | `docker restart` | 0.45 s after bronze's "query started", a run unread | |
  | 6 | `docker restart` | 3.82 s after bronze's "query started", a run unread | |

  - Stops 1-3 come while a realtime run is sent (config.chaos.yaml: late events, 5 % duplicates,
    5 s shuffle). For stops 4-6 the job is stopped, a small run is sent, and the job starts.
  - An outage should stay under 60 s, half the producer's delivery timeout (120 s); a longer
    one is REPORTED. It counts from the moment the stop is sent, because a graceful stop closes
    the broker's listeners seconds before its container exits.
- **A stop counts only if it is proven** (owner, 0d): Docker's events show one exit with the
  right code (137 for SIGKILL; 0 or 143 for a graceful stop), no OOM kill, and the container has a
  new start time. Anything else halts the round.
  - Docker keeps only its last 256 events, about one minute here, because every health check and
    sampler `exec` is an event. So a listener writes them to a file during the round. If its
    stream broke, that last minute is asked instead, and the evidence says so.
  - A killed broker is started only once Docker says it is down: `docker start` before that does
    nothing, and the broker would stay down.
- **Did the producer hit the outage?** Kafka stores when the client created a message
  (CreateTime), and the simulator logs when each acknowledgement came. A stop was exercised if a
  message created before the broker answered again was acknowledged after its exit, and waited
  at least 0.5 s. If there is none, the stop is REPORTED as not exercised; it is not a failure.
  For stops 4-6, the record is how many of the run's messages bronze had not committed.
- **Who lost it?** Every run is read back from Kafka and compared with its manifest and the lake.
  An acknowledged id that is not in the topic: lost by Kafka. In the topic but not in the lake:
  lost by the job. Both are a STOP. End offsets that go back after a stop are an early alarm only:
  new messages can hide a small loss.
- **The job may end with exit 1** when its broker goes away (D2.3: one failed query stops both).
  The harness starts it again when the broker answers, and counts these restarts. Any other end,
  or an exit 1 with no broker stop sent during that start, is a STOP. The evidence keeps the
  error and the time since the broker was back, so that a failure the outage does not explain
  shows (REPORTED).
- **Else judged as D4.7:** verify and the count without Spark for every run, no duplicate in the
  lake, gold and R13, the memory lines per start of the job.
- **The code that stops Kafka is in `e2e/chaos_broker.py`**, not in `e2e/docker_ops.py` as the plan
  listed: two Spark test files import `docker_ops` through `maintenance_run`, so D3.5 would add
  them to this commit's gate for code they never use (owner, 0f).
- **The laptop must stay awake.** On battery it goes to standby after 3 minutes without a key
  press, and everything in WSL stands still with it. On 2026-12-22 that happened during two Spark
  test files (Windows' power events; the wall clock then ran 210 and 248 s ahead of pytest's). In
  a round, timeouts could then look like failures. So the live batch waits for mains power, where
  the laptop never sleeps, and every round records `clock_jump_s` (REPORTED).
- **Limit:** `acks=all` with one broker means the message is in the broker's page cache, not on
  disk. A process kill keeps that cache; a crash of the machine could lose it. Not tested.
- **Landed (live, S8.0-S8.2 at `8220518`, 2026-12-22): PASS.** Every event once, no memory line
  crossed, nothing run twice.
  - **S8.0, the copy of Kafka's volume** (`valkyrie_kafka-data`): a graceful stop (exit 143), then
    `data/backup/20261222T092446Z-pre-broker-chaos-kafka.tgz`. Read back from the archive, 406 of
    406 files have the same sha256. The end offsets were the same before and after.
  - **S8.1, round 5:** PASS in 31.9 min, 309 messages with 292 ids.

    | Stop | Exit | Answered after | What the outage hit |
    |---|---|---|---|
    | 1 SIGKILL | 137 | 27.72 s | 14 messages waited, at most 27.14 s; bronze waited 22.5 s to plan a batch |
    | 2 `docker restart` | 143 | 12.23 s | 9 messages, at most 9.85 s; bronze waited 11.5 s to plan |
    | 3 SIGKILL | 137 | 19.23 s | 14 messages, at most 17.14 s; bronze waited 11.8 s to plan |
    | 4 SIGKILL | 137 | 26.65 s | a running read: batch 518 was planned, its 13 rows came after the outage |
    | 5 `docker restart` | 143 | 10.53 s | bronze waited 10.9 s to plan batch 519 (12 rows) |
    | 6 `docker restart` | 143 | 12.31 s | **no read:** batch 520 had committed its 10 rows 0.19 s before the stop |

  - **Stop 6 came too late for the read.** Its evidence says `unread: 10`, because the harness
    counts from Spark's checkpoint, and Spark writes that after the table's commit (here 0.29 s
    after). So a stop inside a running read was shown once (stop 4), not three times. Since
    slice 8b the harness counts from bronze's table instead (D4.9).
  - **Nobody lost anything.** 309 messages acknowledged, 309 in Kafka, 309 bronze rows. Each of the
    292 ids is once in silver (280) or late (12). No delivery failed, no end offset went back.
    - When the broker died, its last acknowledgement was 0.83 s old in stop 1, 1.84 s in stop 3.
    - Kafka's log says that it repaired its files after each SIGKILL ("no clean shutdown file was
      found"; 56 logs in 0.7-1.1 s), and skipped that after each graceful stop.
    - Lake-wide, bronze holds each of the topic's 16,472 offsets exactly once.
  - **No outage ended the job:** its Kafka clients retried until the broker was back. So the
    restart after an exit 1 is tested only with fakes, and no outage longer than 28 s was tested.
  - **Judged:** verify PASS for the four runs; gold run 19, R13 PASS; 34 silver batches (406-439),
    one control row each.
    - "Not checkable" (REPORTED): R4/R5 on the long run (labels may not hold) and on the first two
      small runs (not isolated), while the last small run passed both; R11 on the long run
      (copies); R15 (no bad copies).
  - **S8.2, the full audit** (`LAYER=all --gold --all-replays`, 10 replays, 19 gold runs): PASS in
    658 s. Its container peaked at 2.083 GiB of 2.5 (S6.3: 2.202).
  - **Memory** (no OOM kill, no swap):
    - **The job peaked at 2.705 GiB, its highest so far** (docker stats; line 2.8). The cgroup's own
      peak was 2.727. In smoke-late (S6.1) it was 2.537.
      - The difference is the heap: 1,530 of its 1,536 MiB were committed, 206 more than in
        smoke-late. All the rest together was a little lower than there.
      - So the heap cannot grow further. What a longer run would add outside it is not known.
      - Heap in use was at most 1.347 GiB, GC 2.1 %.
    - **Kafka's broker holds 0.41-0.48 GiB of anon:** 0.481 before S8.0's stop (two days up), 0.425
      when it answered again, 0.410 a minute later, 0.417 after the round.
    - The 0.63-0.66 GiB in D4.7 are the highest readings of each round, and they include other Java
      processes in Kafka's container: its health check (every 10 s) and the harness's
      `kafka-get-offsets.sh`. Measured: 0.43 GiB with the broker alone, up to 0.54 with one of
      them, up to 0.64 with both.
  - **Left behind (REPORTED):** 10 empty orphan files in late. No standby: `clock_jump_s` was 0.

### D4.9 A recreated Kafka topic is refused (2026-12-22)
A *topic ID* is a UUID that Kafka gives a topic when it is created. If `game-events` is deleted and
created again, the name is the same and the ID is not. The offsets start at 0 again, but the job's
checkpoint still holds the old ones.
- **Why it matters.** Spark's Kafka source (connector 4.1.4) never looks at the ID (read from its
  bytecode). It only compares offsets, per partition:
  - the new topic ends before the checkpoint's offset: "offset was changed", exit 1;
  - it has grown past that offset: Spark reads on from there. The new topic's first messages are
    skipped, and nothing says so. **This silent loss is what the check is for.**
- **The job checks at its start** (`streaming/topic_guard.py`), after the checkpoint guard and
  before bronze's table is touched. It reads the ID through the Java AdminClient in Spark's JVM, and
  keeps it in `data/checkpoints/bronze/_topic_id.json`:

  | What it finds | What it does |
  |---|---|
  | no file | stores the ID, and logs that this start was not checked |
  | the same ID | starts |
  | another ID | refuses, exit 2, nothing written |
  | a file that does not read | refuses, exit 2; the file is never overwritten |
  | Kafka does not answer | tries again for up to 30 s, then exit 1 (exit 2 if silver refuses, see below) |

  A stop request ends that wait after the try in progress (at most 5 s), and the job exits 0. It has
  to: bronze's start-up step alone takes up to 22 s, and Docker kills the job 60 s after asking it
  to stop (D4.3).
- **A silent Kafka must not hide a refusal.** Before this slice the job started its checks without
  asking Kafka anything, so a wrong silver setting was refused (exit 2) even with Kafka away. The
  topic check comes before silver's guard, so it would have ended the job first, with exit 1.
  Therefore, if Kafka stays silent, silver's guards (they only read) run before the job gives up,
  and a refusal wins. They are not simply moved to the front: silver's start-up step takes 15-16 s
  in the live job, and running its guard twice would slow down every start.
- **The harness checks too.** Manifest v6 carries the ID that the simulator read before it sent, and
  bronze's status file carries the one the checkpoint is bound to. The catch-up guard (D1.16) wants
  them equal:
  - v1-v5 manifests have no ID: "not checked", and the output says so;
  - a v6 run is refused if the IDs differ, if the manifest has none, or if the status file has none.
    Otherwise a bug could switch this check off and nobody would notice (owner, 2026-12-22).
  - `make smoke-faults` and the chaos rounds judge from checkpoints, not from the status file. For
    them the job's own refusal counts.
- **Two spellings of one ID.** confluent-kafka prints base64 (`F/rleh6QQ+G9C3/3+lxn9w`), Kafka and
  Java print base64url (`F_rleh6QQ-G9C3_3-lxn9w`). `common/topic_id.py` turns both into Kafka's
  own. It refuses the all-zero ID, which means "no ID".
- **What to do after a refusal. THIS RECOVERY HAS NOT BEEN TESTED.** The refusal prints it:
  1. Stop everything that sends to the topic.
  2. If Kafka's old data can be restored (its volume), restore it. The old ID comes back with it, and
     the job starts as before.
  3. If not: move bronze's checkpoint aside (do not delete it). Create a topic with a **new name**.
     Start the job once with that `TOPIC_NAME` and `BRONZE_ALLOW_REBUILD=1`. Send the messages of
     the recreated topic again, to the new one.

  Why a new name: a message's identity in bronze is (topic, partition, offset), and so is the key of
  a dead-letter row without an event id. Under the old name, offset 0 would exist twice. Deleting
  `_topic_id.json` instead only hides the problem: the next start stores the new ID, unchecked.
- **Limits.**
  - **The ID is checked at the start only.** A topic that is recreated while the job runs is found at
    its next start, not before.
  - The first start with this code cannot check anything. It stores the ID it finds. For this lake it
    was compared by hand: today's topic is `F_rleh6QQ-G9C3_3-lxn9w`, and all 4,141 messages still in
    Kafka have the same text as bronze's row at the same offset.
  - Older code cannot read v6 manifests.
- **`make smoke-recreate`** shows it live on a scratch topic and lake, in job containers of its own:
  the ID is stored; the same topic starts; the recreated one is refused and no file changes; and, with
  the refusal turned off, both of Spark's behaviours above (REPORTED).
  - Turning it off needs `VALKYRIE_FAULT_TOPIC_ID_CHECK_OFF=1` and a checkpoint under
    `/data/scratch/`. No compose file has the variable, and `make faults-config-check` would find it.
  - It holds the only code in the project that deletes a topic. That code refuses every name except
    `game-events-p4-recreate` (unit test).
- **Broker stops are now counted from bronze's table** (owner, 2026-12-22; the reason is D4.8's stop
  6). Unread = the run's messages minus the rows that bronze's commits had added by then, by the
  time of each commit file. A stop is *exercised* if something was still unread when the broker
  answered again. If not, it came too late: REPORTED as not exercised, never a failure.
- **Round 6, `make chaos-gate`,** is the final gate's short round (plan section 14): 5 SIGKILLs (4
  while running, 1 in start-up) during a realtime run, then 2 `docker restart` of the broker. Its
  seed is 20261226, fixed here before it runs. Round 5 drew its delays, and one stop came after the
  read. These two are sent as soon as bronze has planned the batch with the backlog.
- **Alternatives not taken:** the cluster's ID (it stays the same when a topic is recreated); the ID as
  a column in bronze (a schema change for something that is one value per checkpoint); a check in
  every batch (one more Kafka call each time, for a rare operator error).
- **Landed (live, S8b.1-S8b.2 at `3a5023d`, 2026-12-22): PASS.**
  - **S8b.1, `make smoke-recreate`,** 5.1 min, 33 messages on the scratch topic:

    | Start | Result |
    |---|---|
    | 1, a new checkpoint | stored the ID. Kafka, the file, the manifest and the status file agreed |
    | 2, the same topic | started |
    | 3, the topic deleted and created again | **refused, exit 2, after 11.6 s; 0 of 48 files changed** (sha256) |
    | 4, refusal off, new topic shorter (ends at 5, checkpoint at 13) | exit 1, "offset was changed", no new row |
    | 5, refusal off, new topic grown to 20 | **no error, and 13 messages never read** (5 of 5 in the second run, 8 of 15 in the third) |

    - Start 5 is the silent loss, shown once. Verify found the 13 missing ids, and the catch-up guard
      refused the run.
    - The live topic, checkpoints and table versions were the same before and after.
  - **S8b.2, `make smoke`:** PASS, 13 messages, 13 ids. The job's first start with this code logged
    "THIS START WAS NOT CHECKED" and stored `F_rleh6QQ-G9C3_3-lxn9w`: the ID that was compared by hand.
    So nothing was missed. Job peak 1.248 GiB.
  - **Left in place:** the scratch topic, `data/scratch/p4-recreate/` and `manifests/p4-recreate/`.
  - **Not tested:** the recovery steps above, and a topic recreated while the job runs.
  - **Gate:** lint 0; 1489 unit and chaos tests; faults-config-check 0; all 27 Spark test files, 298
    tests, one container each, 0 OOM kills, 0 swap, 12,465 s. The commit's tree is the tested one.

### D4.10 The final Phase 4 gate (2026-12-23)
Plan `docs/plans/phase4-plan.md` section 14, run at `f404148` on 2026-12-22 and 23 with a clean `git status`.
The last code commit is `3a5023d`; the commit after it changes only README.md and docs/DECISIONS.md.
Outputs: `docs/evidence/phase4/gate/`.
- **Results (VERIFIED): PASS.**
  - `make lint` and `make test-unit` (1489 passed; 1490 since `d50be50`, see below) exit 0, also in a fresh
    clone; `make faults-config-check` prints 0.
  - 298 Spark tests in 27 files, one JVM each, all passed: 12,465 s, 0 OOM kills, 0 swap, highest anon
    3.622 GiB of 4. **The suite ran in slice 8b,** on the tree of `3a5023d`. It counted for the gate
    because only docs had changed since (owner, 0h).
  - The live batch, 12 commands: 1,233 messages, 8 SIGKILLs of the job, 2 restarts of Kafka. Every event is
    stored exactly once, and every command passed.
  - `make verify LAYER=all VERIFY_ARGS="--gold --all-replays"`: PASS in 726 s. R12 all 9 parts 0 over 11
    replays, R13 all 7 parts 0.
  - `make log-check`: 10 of 10 tables complete and protected.
- **Round 6 (`make chaos-gate`, seed 20261226): PASS in 27.1 min,** 268 messages.

  | Stop | Landed | Last write | Silver P / C |
  |---|---|---|---|
  | 1 SIGKILL | silver batch | silver | 476 / 475 |
  | 2 SIGKILL | start-up, 476 pending | silver | 476 / 475 |
  | 3 SIGKILL | silver batch | late | 478 / 477 |
  | 4 SIGKILL | silver batch | silver | 478 / 477 |
  | 5 SIGKILL | silver + bronze batch | none | 480 / 479 |
  | Kafka restart 1 | bronze had planned the batch: 14 of 14 messages unread | | |
  | Kafka restart 2 | the same: 12 of 12 unread | | |

  - Kafka answered again after 16.41 and 12.08 s. No outage ended the job.
  - So the counting from bronze's table (D4.9) works live: both restarts hit a running read.
- **Where the verdicts come from:**
  - R4/R5: smoke-late's own verify, PASS and isolated (margin 391 s), as in D3.12 ruling 4.1 A. The final
    verify's run has bad data on purpose, so it cannot judge them.
  - `smoke-faults`: two runs, one point each (next item).
- **The gate took three starts. Both stops were the gate script's fault, not the pipeline's** (WHAT_BROKE):
  1. The script left the job running, so `make smoke-stop` refused to begin (exit 2, nothing sent).
  2. Claude Code had added a guard to the script, unasked, to stay within the approved number of kills. It
     ended `smoke-faults` by mistake: `after_resolutions` had been judged PASS, `inside_bronze` had not been
     judged to the end.
- **Decisions of the owner (2026-12-23):**
  - Runs that passed before a stop keep counting while the code is the same.
  - `after_resolutions` counts from the run that was ended; only `inside_bronze` ran again. It passed on its
    first try: batch 560 planned, not in the table, 13 rows after the restart.
  - **Rules for a gate from now on:** only the project's own commands and harness judge or end a run, and a
    script of Claude Code only starts runs and records. After a mistake in such a script, the run is started
    again from the beginning, once per run, and the report says so.
- **Memory** (no line crossed): job container at most 2.464 GiB (smoke-validcopy), heap at most 1.046 GiB, GC at
  most 1.9 %. The full verify peaked at 2.196 GiB of its 2.5.
- **Reported, no failure:**
  - "Not checkable" in round 6: R4/R5 on the long run (labels) and on the first small run (not isolated), R11 on
    the long run (copies), R15 (no bad copies). The last small run passed R4 and R5.
  - Left behind by round 6: 1 more 0-byte orphan file in the control table (now 3), and some empty ones in late.
  - `make smoke-stop` prints "it was stopped when we began" also after it refused because the job was running,
    and it does stop the job. README lists it as a known limit. Not fixed here: a code change would need the
    gate's tests again.
  - The owner deleted the scratch lake of D4.3, `data/scratch/p4-stop/`, on 2026-12-21.
- **After the gate, only `docs/`, `README.md` and `tests/` changed** (from `f404148` on; the code is still that of
  `3a5023d`).
  - **Why tests:** Claude (mentor) ran `f404148` on a second computer, and 2 of the 1489 unit tests failed. They passed
    only on a machine set to UTC, because the fakes printed Docker's times in a wrong format. The fakes are
    fixed in `d50be50`, and one test is new (WHAT_BROKE). `e2e/` was not touched: it reads real Docker times
    correctly.
  - **Now:** 1490 unit tests pass with `TZ` set to UTC, Asia/Kolkata and America/Los_Angeles, in the repo and in
    a fresh clone.
  - **The gate still counts,** because no file that a live run or a Spark test uses has changed. The import graph
    proves it (`docs/evidence/phase4/after-gate/import_graph.py`, output in `import-graph.txt`):

    | Start from | Files reached | Changed files among them |
    |---|---|---|
    | live runs: all 83 Python files of `e2e/`, `streaming/`, `simulator/`, `common/`, `bench/`, `docker/` | 83, none in `tests/` | none |
    | all 32 files of `tests/spark/` | 79, two of them in `tests/` outside `tests/spark/`: `gates_corpus.py`, `gold_corpus.py` | none |
    | control: `tests/chaos/` | | both changed files, so the script can find them |

    The import graph covers Python only. For all other files `git diff --name-only 3a5023d HEAD` is enough: the
    Makefile, the configs, the Docker files and the test fixtures are not in it. The Docker images copy only
    `common/`, `streaming/`, `simulator/`, `docker/` and `requirements/`.
- **For the next phase's first commit** (owner, 2026-12-23):
  1. `docker_time()` must refuse a time it cannot read. Today it reads a text without a zone as local time and
     says nothing.
  2. `make smoke-stop` must not stop a job that it refused to work with, nor say "it was stopped when we began".
  3. CI runs the unit tests in two time zones. The repo has no CI yet.

  All three are done in Phase 10a (D10.1, D10.3).

## Phase 10a: CI

### D10.1 Lint and unit tests on every push (2026-12-23)
`.github/workflows/ci.yml` runs `make venv`, `make lint` and `make test-unit` on GitHub's machines, for
every push to any branch and for pull requests.
- **Why:** until now every gate ran on the owner's laptop. Phase 4 showed the limit of that: a fresh clone
  on the same laptop is not a fresh machine (WHAT_BROKE, "Two unit tests passed only on a machine set to
  UTC").
- **Two time zones, UTC and Asia/Kolkata,** because of that same entry. GitHub's machines are set to UTC, like
  the laptop, so one run in UTC would not have found those two tests. Both zones always run to the end
  (`fail-fast: false`), so the result shows whether a failure depends on the zone.
- **A fixed Ubuntu version, `ubuntu-26.04`.** `ubuntu-latest` moved from 24.04 to 26.04 this autumn. With
  "latest", a push can turn red although nothing in the repo has changed.
- **Actions are pinned by commit,** with the version as a comment. A tag can be moved to other code; a
  commit cannot. The version of `uv` is pinned too, and its cache is off, so every run installs from
  the pinned lists.
- **A read-only token and no secrets.** The workflow may only read the repo (`contents: read`), and the
  checkout does not leave the token on the machine's disk (`persist-credentials: false`).
- **The workflow calls the Makefile,** so CI and the laptop run the same commands.
- **What it does not do:** no Docker, no Kafka, no live run. Those stay on the laptop.
- **Alternatives not taken:** more time zones (two are enough to show that a test depends on the zone); a
  fresh clone on the laptop only (it shares the laptop's settings).
- **Landed (on GitHub, 2026-12-23): green on good code, and red on the old fault.** Read from GitHub's public API.

  | Branch | Commit | Run | UTC | Asia/Kolkata |
  |---|---|---|---|---|
  | `phase-10a` | `25711ca` | [51342428200](https://github.com/aaryaa-e13/valkyrie-telemetry-pipeline/actions/runs/51342428200) | green, 16 s | green, 24 s |
  | `ci-red-proof` | `311df82` | [51349884122](https://github.com/aaryaa-e13/valkyrie-telemetry-pipeline/actions/runs/51349884122) | green, 22 s | **red**, 21 s |

  - `ci-red-proof` is the first CI commit with the old tests of WHAT_BROKE's entry put back. In its red job, `make venv`
    and `make lint` passed and `make test-unit` failed. So CI finds the fault that the laptop did not, and
    only the second time zone finds it. The branch is never merged.
  - **A push without a run is not a pass.** The first push of `ci-red-proof`, together with `phase-10a`, started no
    run, and we don't know why. Pushed again alone, it ran. **Rule:** look for the run of that very commit; do
    not take the absence of a red mark for a green one.

### D10.2 The Spark suite on GitHub (2026-12-23)
`.github/workflows/spark.yml` runs all Spark tests on GitHub's machines when a push changes a file that
they use (the list is in the workflow), or when someone starts it by hand.
- **What it is for:** a phase gate may count this run instead of the laptop's, once it has been green on
  GitHub once. On the laptop the suite took 12,465 s in the last gate (D4.10), and nothing else that
  needs the memory can run beside it.
- **What is the same as on the laptop:**
  - the image recipe: `make spark-image` builds it from the same Dockerfile, pinned lists and jar hashes;
  - the limit: 4 GiB for each test container (`make test-spark`);
  - one JVM per test file.

  An OOM kill ends the test process, so that file fails and the machine's job turns red.
- **What is not recorded there: memory peaks.** The laptop's gates sample them (highest 3.622 GiB of 4, D4.10).
  GitHub shows only that a file stayed within the limit.
- **The files are divided by number, not by a list.** 11 machines sort `tests/spark/test_*.py`, count the files,
  and each takes every 11th. A new test file joins by itself, and none can be forgotten. By the
  laptop's times of D4.10 the shares take 1 to 36 minutes; each machine may take 90.
- **When counting a run for a gate, compare the number of files with the repo** (27 today, 298 tests).
  `make test-spark` with an empty list of files exits 0, so a machine without files would be green too. With
  27 files and 11 machines that does not happen.
- **It does not replace live runs.** The tests use no Kafka broker.
- **Alternatives not taken:** one machine for the whole suite (3.5 hours at the laptop's speed); a list of files
  per machine (evenly loaded, but a new file could be left out without an error).
- **Landed (on GitHub, 2026-12-23): 11 of 11 machines green** on `25711ca`, run
  [51342428185](https://github.com/aaryaa-e13/valkyrie-telemetry-pipeline/actions/runs/51342428185).
  - The slowest machine took 18 min 28 s. All together took 94 minutes, against 208 on the laptop (12,465 s).
  - The machines shared all 27 files. This follows from the workflow's rule and the files in that commit; the
    public API shows each machine's result, not its list of tests.
  - **A phase gate may count this run from now on,** with the check of the number of files above, and only the run
    of the very commit that the gate tests (D10.1's rule). A push that changes none of the workflow's listed
    files, such as a docs commit, starts no Spark run. That is intended.

### D10.3 Two leftovers of Phase 4: docker_time() and smoke-stop's clean-up (2026-12-23)
Both were on D4.10's list. The code is in `e2e/smoke_stop.py`; the job itself is unchanged.
- **`docker_time()` never guesses.** It raises `ValueError` for a text that it cannot read, and for a time without
  a zone. Before, Python took such a time as local time, which is wrong on every machine not set to UTC.
  - "Z" and "+00:00" are read right, with 0 to 9 digits after the dot. Other zones, like "+05:30", too.
  - `None` (Docker gave no value) and Docker's zero time (year 1: the container has not finished) still give
    `None`. An empty text is now an error.
  - **Why a pattern of our own, and not only Python's `fromisoformat()`:** in Python 3.11 that function skips
    whatever follows the sixth digit. It reads `18:00:01.1234567x9Z` without an error.
  - An error ends the run as a failure: `make smoke-stop` with exit 2, a chaos round as halted, which is never a
    PASS.
  - **Compared once, by hand:** the old and the new function give the same result for all 48 Docker times in
    `docs/evidence/phase4/` (20 different ones), with the process set to UTC and to Asia/Kolkata. So no
    recorded result changes.
- **`make smoke-stop` stops only its own job.** The clean-up at the end runs only if the first checks
  (`preflight`) had passed: they show that the job was stopped when the run began, so a job that runs later was
  started by this run. After a refusal nothing is touched, and the output says "nothing was started or
  stopped: the job is as it was".
- **Tests:** 67 new unit tests, 1557 in all. 27 of the new ones fail on the old code.
- **Landed (live, 2026-12-23): PASS,** no messages sent, on the code of this commit:
  - `make spark-up`, then 1 minute until the lake was idle. `make smoke-stop` refused with exit 2, and the same job
    still ran: the same start time (12:48:05.142050393Z) and the same process.
  - `make spark-stop`, then `make smoke-stop E2E_ARGS="--at 5,20,30"`: PASS in 90.8 s. The stops hit the JVM start,
    bronze's and silver's start-up step; exit 0 each.
  - Before and after: 17,718 messages in Kafka, 17,718 rows in bronze, and the same version of all 10 tables. The
    job's container peaked at 1.372 GiB in the first start and at 1.027 GiB in the three stops (the kernel's
    counter, file cache included); no OOM kill.

### D10.4 On GitHub the Spark image gets three tries, a test gets one (2026-12-24)
- **What happened:** in run [51619447101](https://github.com/aaryaa-e13/valkyrie-telemetry-pipeline/actions/runs/51619447101) one machine of 11 was red, in the step "build the Spark image". No test had
  run there. The repeat of the same commit was green on all 11.
- **Now** that step builds up to three times, with 30 s in between, and leaves a warning on the page for each failed try. The third failure is red.
- **Why only this step:** it downloads from other people's servers, so it can fail without a fault of ours. A test that fails once and then passes is a finding, and a repeat would hide it.
- **What it costs:** a build that is really broken is red a few minutes later.
- **Alternative, not taken:** an action from the marketplace that repeats steps. It would be one more piece of foreign code in the workflow, for five lines of shell.
- **Tests** (`tests/unit/test_spark_workflow.py`): the workflow's own lines run with a stand-in for `make`. Two failures and then a success: green, after two pauses. Three failures: red. A failed test: red
  after one call. Four planted mistakes, all red.
- **Not shown:** a real failed download on GitHub. The stand-in shows the shell lines, not the cause.

## Phase 6: the warehouse (PostgreSQL and dbt)

### D6.0 Versions, the loader and the shape of the warehouse; what the probes found (2026-12-23)
Plan `docs/plans/phase6-plan.md`, approved 2026-12-23. The warehouse is a copy of silver and late in Postgres, with
tables built by dbt that must equal gold at the same cut. The streaming job, `common/` and the simulator do not change.
- **dbt-core 1.12.8 with dbt-postgres 1.11.0, Postgres 18.7.** dbt 2.0 has no Postgres adapter yet. Postgres 19
  offers nothing that we need, and its first bug-fix release comes in February 2027.
- **A loader of our own in Python, not Spark over JDBC and not DuckDB.** All rows and the record of the load go into
  one transaction. Spark commits each partition on its own, so it would need a staging table and a second step. DuckDB
  would do it too, but with two extensions whose versions are not in our pinned lists. The price: the loader knows only our
  kind of Delta table, and refuses everything else.
- **It loads the cut of the newest completed gold run,** not the newest recorded cut. It is a little older, but every
  load can be compared with gold.
- **One row per accepted pick in the player table,** not per match and player id. Bad data can give two picks of one
  match the player id "0"; one of the two games would be lost.
- **SCD2 as a model from dates, not as a dbt snapshot.** A snapshot cannot be built again from nothing.
- **After patch 14.4 the simulator keeps sending 14.3.** Its default is pinned by tests, and no join uses the time.
- **Anti-cheat is a Phase 6b of its own.** It changes the simulator and the manifest; this phase changes neither.
- **dbt has its own environment, `.venv-dbt`** (`make venv-dbt`): it brings 60 packages, some in other versions than the
  tests use. Its usage statistics are off.

**What the probes found (slice 6.0).** The live lake was only read. No answer changed a decision or a gate.

| Question | Answer |
|---|---|
| Does dbt-postgres 1.11.0 work with Postgres 18.7? | Yes: a table and an incremental model, built twice |
| Is dbt's `delete` and `insert` one transaction? | Yes, by Postgres' own statement log: one `BEGIN`, temporary table, `delete`, `insert`, `COMMIT` |
| Does a killed dbt leave a session behind? | With `client_connection_check_interval` = 1 s it was gone after 0.8 s (waiting for a lock) and 0.9 s (in a long query). **Without it, it was still there after 12 s,** both times |
| How do Spark's times arrive in pyarrow? | As INT96: nanoseconds without a zone. They are UTC, and the loader has to say so |
| Does Postgres fit in 0.5 GiB? | Yes. Loading 1,006,260 rows and grouping them by match: at most 193 MiB of its own and shared memory, no OOM kill |
| Memory on the laptop | Loader 135 MiB for 16,771 rows and 130 MiB for 1,006,260; dbt 153 MiB |
| How fast is the loader? | About 41,000 rows per second, one process. So 50 million rows would take about 20 minutes (computed, not run) |
| What do the live files hold? | 16,771 rows in 465 files. **One OPTIMIZE** (silver's version 269: 9 files added, 274 removed, no row changed). No deletion vector, no deleted row, one protocol version. **Files from before Phase 3 lack the columns `quality_flags`, `origin` and `replay_id`** |
| "0" players and unknown champions? | 7 picks have the player id "0", never two in one match. No unknown champion. Every event is on patch 14.3 |

- **Not measured:** DuckDB's memory and Spark's speed over JDBC. Neither was chosen, and DuckDB was not among the
  approved downloads.
- **A trap in the probe itself:** the first try "without the check" looked as good as the one with it. A setting on
  Postgres' command line beats `ALTER SYSTEM`, so the check had never been off. A setting on the role wins over both.
- **The image** `postgres:18.7` is pinned by its digest,
  `sha256:5bf055c7e002b432aea71501b03b09c53097f68e4456a87529efb48637fae579`.

### D6.1 Slice 6.1: Postgres and the loader (2026-12-23)
`make warehouse-up` starts Postgres (Compose profile `warehouse`). `make warehouse-load` (from D6.4 on) copies the newest
gold run's cut of silver and late into `raw.events`. Tests: `make test-warehouse`, on a small real Delta table.
- **One transaction per load.** Take the lock, find the files, copy silver's rows, copy late's rows, compare the counts,
  write one row to `raw.loads`, commit. A load is there with its record, or not at all.
- **Which files:** the first load takes the files that are live at the cut. A later one takes the files added since the last
  cut, but only those with new rows. OPTIMIZE writes old rows into new files (`dataChange=false`).
- **Three checks on every load:** the primary key `event_id` (an event in silver and late, or loaded twice, ends the load);
  the number of rows, counted by Postgres and compared with the Delta log; and each file's size.
- **It refuses (exit 2, nothing written):** no gold run, or an unfinished one; an older cut; another table id; a commit that removes
  rows; a deletion vector; an unknown protocol or action; a gap in the log; a file that is gone, has another size, no row
  count or is added twice; a needed column that is missing, has another type or is a partition column; a character that
  Postgres cannot store (below). A second load at the same time was a refusal too, until D7.2b: now exit 1, "busy".
- **A new column in the lake does not stop the load,** but the output names it (`unknown_columns`). Stopping would turn every
  added column into an outage; saying nothing would hide it.
- **Two traps that the quality gates let through:**
  - *Far-future times.* An event time may lie in the year 2999 (a soft flag, so the row is kept). pyarrow reads Spark's times
    as nanoseconds by default, which end in 2262, and gives another year without an error. The loader reads
    microseconds, Spark's own precision.
  - *The NUL character* in a text field, for example in `item_id`. Silver keeps such an event, Postgres cannot store it. The
    loader names the event and refuses. It does not change the text, because then Postgres would no longer
    equal the lake. So **one such event would stop the warehouse until someone decides**. None exists today.
- **The password** is random, written into `.env` by `make warehouse-up`, and never in git. The port is open on this laptop only.
  Postgres keeps the password that it had when its volume was new.
- **No parallel workers in Postgres:** they need more shared memory than Docker gives a container by default.
- **The fixture lake** (`tests/fixtures/warehouse_lake`, 53 files, 344 KB) was made once by Spark with the job's own table code
  (`tests/warehouse/make_fixture.py`). Cut 2 is exactly the shared gold corpus. Its oldest files lack Phase 3's three
  columns, and one OPTIMIZE lies between cut 2 and cut 3, both as on the live lake. The real gold job ran at each cut, and its
  tables equal the ones written by hand before.
- **The checks E1 and E2** (`tests/warehouse/checks.py`) share only the reader of the Delta log with the loader. E1 lists the files from the whole log,
  not from "what was added since", and compares every row and column. The tests also compare with the Python
  rows that Spark was given.
- **The warehouse tests are not part of `make test-unit`:** they need Postgres. Without it they fail; they are never skipped.
  `spark.yml` leaves `tests/warehouse/` out, so they do not start the Spark suite.
- **Results (2026-12-23):** a naive loader (every added file, no refusal) failed 30 of the 33 tests; the real one passes all.
  On the live lake, only read, into a scratch database: 16,771 rows of 465 files in 3.6 s, 145 MiB, E1 and E2 without a
  finding.

### D6.2 Slice 6.2: the two facts, champion stats, and the incremental step (2026-12-23)
The dbt project is `warehouse/dbt/`; `warehouse/dbt_run.py` starts it. Four schemas: `raw` (loader), `staging` and `marts` (dbt),
`ops` (state, from slice 6.4 on).
- **`fct_match`** is one row per match and has gold's 17 columns by gold's rules, written a third time. Spark computes gold,
  Python checks it (R13), and now SQL gives the same tables. **`fct_player_match`** is one row per accepted pick.
  **`champion_patch_stats`** is built in full each time, because it has a few dozen rows.
- **Incremental by match, not by event.** A load touches some matches. All events of those matches are read again, and `delete` and
  `insert`, in one transaction, replace their rows. Reading only the new events is the usual mistake: a late event would
  then make a match out of itself alone. Tried on purpose: the build fails.
- **Each table remembers its own newest load** (`built_load_id`) and is asked itself what it missed. One common note
  "built up to load 7" would be wrong after a kill between two tables.
- **A player is "known"** if the id is no placeholder and no other pick of the match has it. For the others the counts are NULL, not
  guessed. What no player row can hold is counted per match (`kills_without_player` and three more), so players plus
  rest is always the match's total. A dbt test checks that.
- **Contracts and keys:** names, types, NOT NULL and primary keys of the marts are fixed in `_marts.yml`, and Postgres enforces
  them. So "one row per match" is not only a test that runs afterwards.
- **Flags are sorted in byte order** (`collate "C"`), as Spark does. In the database's language order the same flags come in another order.
- **The limit of the incremental step:** it trusts the load ids. If an event came under an old load id, no model would see it.
  The loader never does that, and the dbt test `match_events_equal_raw` would find it.
- **Tests:** equal to the hand-written tables at cut 2 (the shared corpus) and cut 3; equal to Spark's gold at all three cuts; E4
  (incremental equals a full build beside it) after each load; only the touched matches are written again, seen in Postgres' own
  row versions. Four planted faults, each found by exactly the check that is meant for it. The fourth, a changed number in a
  match that no load touches, is seen by none of dbt's tests, only by E4.
- **Extra check on the live lake's cut** (2026-12-23, only read, in a scratch database): 733 matches and 20 champion rows, equal to gold
  in every column. 7 of the 3,240 picks have no known player. The release step that makes this a rule is slice 6.4.

### D6.3 Slice 6.3: champions by patch (SCD Type 2), patches, players, and no date dimension (2026-12-23)
Two seeds with invented content: `patches.csv` (patch, release time) and `champion_changes.csv` (one row for each patch that
changed a champion). A unit test ties them to the simulator's 20 champions.
- **`dim_champion`** has one row for each span of patches in which nothing about a champion changed, with `valid_from` and
  `valid_to`. The next change closes a version; the newest one is open (`valid_to` is NULL).
- **A pick joins by its own patch,** through that patch's release time. Not by the time of the match and not by the time the
  event arrived. A server that is not updated yet still plays 14.3 after 14.4 is out; a join by time would give its picks the
  14.4 numbers. In the fixture 4 named picks show the difference, and joining by time turns the tests red.
- **From dates, not a dbt snapshot.** A snapshot compares today's table with its last copy. It cannot be built again from
  nothing, and it notes at most one new version per run. It fits a source that overwrites itself. Our seed keeps its
  own history, so the same seed always gives the same table.
- **`unknown` is a row, not a NULL.** A champion or patch that no seed knows joins the row `unknown`. No fact row falls out, and the
  number of such picks is one simple count.
- **A corrected seed reaches old rows.** The facts store the key of the version. If a seed changes, no load touches the old
  matches, so the incremental step also takes every match whose stored key no longer fits. Without that rule the test is red.
- **`dim_player`** is one row per player id, built in full. It has no history, because the events hold nothing about a player that
  could change. The id "0" is marked as a placeholder: it can stand for many players.
- **No foreign keys.** dbt replaces a whole dimension at each build, and a foreign key would block that. The dbt test
  `facts_have_their_dimension_rows` checks the same.

**Why there is no date dimension.** A date dimension is useful if days have attributes of their own: holidays, a fiscal calendar,
a season. Or if a report needs a row for days on which nothing happened. We have neither.
- The question of this warehouse is "by patch". Our calendar is `dim_patch`: it says which span of time belongs together.
- Day, week and month come from `start_time` with `date_trunc`. A date table would only repeat that column and add a join.
- It would also hide a choice: a match can start on one day and end on the next, and a day depends on the time zone.
- **When I would add one:** with ranked seasons, tournament days or holidays to compare, or with a BI tool that needs every day. It
  is then one more seed or `generate_series`, and no fact has to change. Region is left out for the same reason: it has a
  name and nothing else.

**Tests:** the versions, the version of all 56 picks, and the patches equal tables written by hand from the seeds. Six planted faults:
`valid_to` one day later, one day earlier, a second open version, a change on a patch without a date, a missing player row, a
pick joined by time. Each turns exactly one dbt test red.

**The lineage graph** stands in the README, and a test compares it with dbt's own manifest. dbt's page with every column and test
comes from `make dbt-docs` (`dbt docs generate --static` on the fixture lake, in a scratch database), into a folder that git ignores.
*Corrected 2026-12-24:* until then a copy of that page lay in the repo as `docs/dbt-lineage.html`. It still showed slice 6.3 after the
models had changed (found by the mentor). A stored copy of something that can be made in half a minute only grows old.

### D6.3b Five fixes after the mentor's review (2026-12-23)
The mentor (Claude, on a second machine) reviewed slices 6.0 to 6.3 and found five faults that all 62 tests had missed. Each fix has a
test that was red before.
- **F5, speed: the incremental build was far slower than a full one.** Nobody could see it with our 16,771 events. Three causes:
  - *An OR of two lists.* "This match was touched, or its key is stale" were two lists with an OR. Postgres then cannot use a semi join
    (one pass that asks "is it in the list?"). It hashes each list only while its estimate fits into `work_mem`; above that it
    walks the whole list for every event. Now it is one list, a `union`.
  - *All picks were sorted* to find out which player ids are unique, and only then the untouched matches were left out. Now the
    facts apply the same rule (macro `picks_of`) to the events that they read anyway.
  - *JIT.* Postgres compiled each query to machine code first, because its cost estimate was high: 2.2 of 2.3 seconds for 40
    new matches. `jit=off` for this server: our queries are many and short.
- **F1, correctness: one build reads one load.** If a load came between the two facts, the second fact saw events that the first one had
  not read, lost them in the join, and noted that load as done: 18 picks were missing for good, and every later build was red. Now
  the caller passes `load_id`, and every model and check reads up to that load.
  - There is no default: a build that does not know its load fails.
  - A build for an older load than the tables hold is refused (Airflow can run an old task again). So is an unknown load.
  - One guard more than asked: the second fact takes the winner from `fct_match`. If that has not read a match's newest load yet,
    a NOT NULL ends the build. A wrong order then costs a red build and not a row.
- **F2: a rebuilt lake could look "up to date".** Version numbers start again in a new lake. The loader now compares the table ids first,
  then "older", then "up to date".
- **F3: silver accepts values that the warehouse cannot hold.** One check in the loader names the event, the column and the reason, and
  ends with exit 2 and nothing loaded. It covers NUL (now in the flags too), times outside the years 1 to 9999, keys over 200
  characters (an index entry holds at most 2,704 bytes), and gold over 10^12 (found while fixing: a match's sum would not
  fit into its column).
  - **Open point for Phase 5: the right place is the quality gate** (rules version 3). There such an event would become a dead letter,
    and the rest would go on. Now one such event stops the warehouse until someone decides. Phase 6 does not change `streaming/`.
- **F4: another password.** Postgres takes the password only when its volume is new. A second clone or a deleted `.env` makes a new
  password, and every test then failed with "password authentication failed". `make warehouse-up` now tries one connection at its
  end. A wrong password is exit 2 with the two ways out. The volume is never deleted for this.

**Times for 1,000,000 generated events (20,000 matches), then a load of 100 new matches, on this laptop:**

| Build (seconds) | `fct_match` | `fct_player_match` | the whole `dbt build`, without tests |
|---|---|---|---|
| Full, before | 20.7 | 16.2 | 49 |
| Incremental, before | 467 | 449 | 927 |
| Full, after | 22.5 | 18.9 | 55 |
| **Incremental, after** | **0.8** | **1.5** | **15** (about 8 s of it is dbt's start) |

One run each. The two "before" rows were measured while tests ran beside them, so they are a little too high.

The mentor's machine: full 20 s, incremental before 422 s. A test keeps it so: 200,000 events with a small `work_mem`, where the old
code needed 79 s for the two facts and a full build 7 s.

### D6.4 Slice 6.4: one command, compared with gold, released (2026-12-23)
`make warehouse` = load, build, compare, release (`warehouse/pipeline.py`). Each step is also a command of its own that takes the load id
and prints one line, so that Airflow can run and repeat it. Exit codes: 0 done, 1 failed (trying again can help), 2 refused
(it cannot). dbt's own code 2 means "unhandled error", so the pipeline translates it.
- **It always builds and compares, also if nothing is new to load.** Only then a killed build or a changed seed heals by itself.
- **`ops.builds` and `ops.releases`.** dbt changes the marts in place. So a build notes itself *before* it touches a table: from then on
  `ops.status` says "not released". Only the newest build can be compared, and only an equal one released.
- **The comparison uses the gold run of that load,** at the table versions that this run wrote into `gold/_runs`. Gold may run again
  during the build; "the newest gold" would then compare two different cuts.
- **Nothing compared is a failure.** Two empty tables have no difference, but they mean that something was lost.
- **One run at a time:** the run's session holds an advisory lock, which goes away with the session. If a run is killed, the kernel kills
  its dbt too (`setpriv --pdeathsig`), and the next run waits for the last session of it to end, 15 s at most, or ends (since D7.2b with
  exit 1, "busy").
- **Rebuild** (`make warehouse-rebuild CONFIRM=1`) drops `raw`, `staging` and `marts` and loads everything in one transaction. Load ids go
  on. Tried on purpose: if they start at 1 again while the marts remember load 2, every later build stays red. `ops` keeps its
  history. If the rebuild is killed before dbt starts, a normal `make warehouse` finishes it.
- **The `reader` role** reads `marts` and `ops`, not `raw`, and writes nowhere, not even temporary tables. dbt replaces whole tables, and a
  plain grant goes away with the old one: after the second build 4 of 6 tables were lost. `alter default privileges` gives the
  right to every new table. The role has no login yet; the dashboard (Phase 9) gets one as a member of it.
- **CI:** a third job runs `make test-warehouse` on GitHub, with Postgres from `docker-compose.yml`.
- **A failing test no longer prints the Postgres password:** it is a text type that hides itself in tracebacks and logs.

**On the live lake** (gold run 21, silver version 448, 2026-12-23): 16,771 events, 733 matches and 20 champion rows, **equal to gold in every
column**. 14 s for everything.

**Every kill and purchase without a known pick is explained.** On that cut 103 kills, 105 deaths and 228 purchases belong to no player row. The
manifests' seeds give the original events back, so each action has its original player and that player's pick. All 436 are planted
bad data, nothing is left over:

| | kills | deaths | purchases |
|---|---|---|---|
| The player's pick is a dead letter | 81 | 92 | 192 |
| The pick was accepted with the id "0" | 11 | 10 | 10 |
| The action itself was changed (id "0", or killer = victim) | 11 | 3 | 26 |
| Not explained | 0 | 0 | 0 |

**Tests:** four planted differences to gold, two empty sides, a gold file that is gone, old tasks run again, a second run, a killed
run's dbt, a rebuild from a new lake with a kill in the middle, the reader's rights after the second build.

### D6.5 Slice 6.5: three patches through the whole pipeline (2026-12-23)
Until now every match in the lake was of patch 14.3. Four small runs went through Kafka, Spark, gold and the warehouse. 14.4 "came out" at a
fixed time that day, T = 17:00:00 UTC (`warehouse/dbt/seeds/patches.csv`). **Every expected row was written down before anything was
sent:** 8 matches, 80 picks with their champion version, and the late events.

| Run | Patch | Played | Events | Late | Picks that a join by time would give another champion version |
|---|---|---|---|---|---|
| A | 14.2 | 20 October, sent two months later | 38 | 38 | 0 |
| B | 14.3 | starts 11 s before T, ends 2 min after | 42 | 0 | 6 of 20 |
| C | 14.4 | from T on | 35 | 28 | 0 |
| D | 14.3 | starts 1 min after T: a server that is not updated yet | 39 | 3 | 8 of 20 |

- **Result: 0 differences** in every column of both facts, after each run and again after all later runs. Gold and the marts were equal after
  every load.
- **Late is normal, and it does not matter for the marts.** Runs C and D play almost at the same time as B, but were sent after it.
  The watermark had moved on (newest event so far minus 60 s), so parts of them went into the late table. The expected watermarks
  were right to the millisecond. Silver and late together give the match.
- **The join by patch is the point of this slice.** The match itself says which patch it was played on. A join by time would have shown 14 of
  80 picks with a champion that did not exist on their server.
- **"Matches outside their patch's dates" is reported, not refused.** It rose from 0 to 2 (run D). Since T, every run with the simulator's
  default patch, 14.3, counts there too: 3 matches of the bad-data run below.
- **R4 and R5 were not judged for these runs** ("not isolated": the lake holds newer events). That was expected for run A and is the
  same rule as in Phase 4 (D4.2). Every id was found once, R6 passed.

**An old match that changes.** A bad-data run (`make smoke-bad`) was loaded. Its SEA match was not in the marts: all its 37 events were dead
letters, because the rules of version 1 do not know that region. Then the replay under rules version 2, gold, and a second load:

| Table | Rows | Changed or new | Expected |
|---|---|---|---|
| `fct_match` | 748 → 749 | 1 | the SEA match |
| `fct_player_match` | 3,351 → 3,357 | 6 | its 6 picks |
| `champion_patch_stats` | 48 → 48 | 6 | the 6 champions on 14.3 |
| `dim_player` | 2,419 → 2,420 | 6 | its 6 players, one of them new |
| `dim_champion`, `dim_patch` | 33, 4 | 0 | 0 |

No row of another match was even written again (Postgres' own row versions are the same).

### D6.6 Slice 6.6: thirteen kills, and what they leave (2026-12-23)
`make test-warehouse-kills` (`tests/warehouse/kill_points.py`). Each test starts the real pipeline as its own process, in a scratch database
that already holds the load before. The process stops at a known moment and says so. **Three proofs for every kill:** `pg_stat_activity`
shows that the session is at that moment, the exit code is 137 (SIGKILL), and the state it left is the expected one. Then the same command
runs again, normally, and E1 to E5 must hold: raw equals the files, one row per load, marts equal gold, marts equal a build from
nothing, and no session, lock or temporary table is left.

| # | Killed | When | What it left |
|---|---|---|---|
| K1, K2 | loader | silver copied, late not; load noted, not committed | nothing at all |
| K3 | loader | right after the commit | the load, once; the marts still of the old load, and `ops.status` says so |
| K4 | Postgres | in the middle of the copy | nothing, after its own recovery |
| K5 | Postgres | right after the commit | the load: a commit survives |
| K6 | dbt, and once its wrapper | between the two facts | one fact new, one old, not released. dbt's process and its waiting session are gone, although the lock that it waited for was still held |
| K7 | dbt | between `delete` and `insert`, in each fact | other sessions still see every old row |
| K8 | Postgres | while dbt builds | dbt ends with an error; not released |
| K9 | wrapper | compared, not released | not released, and the next run releases |
| K10 | wrapper | a rebuild: in the middle of its copy, and right after its commit | the whole old warehouse; or the new events and no marts, which the next run builds |

- **All green on the fixture lake, and with the live lake's rows** (all but K5 and K8, which only ran on the fixture): 13,173 events first,
  3,970 in the load that is killed. The lake was only read: the list of its 120,307 files, sizes and times was the same afterwards.
- **What the live rows showed:** in the live lake no old match had ever changed between two gold runs, because gold always ran after whole matches had
  arrived. So `delete` had nothing to delete there, and K7 could not take place. The test now gives the older load a late table that is 30 versions
  behind. Then real late rows come to matches that are already in the marts. (The replay of 6.5 did not help: its match was new.)
- **The tests can fail** (each fault in a copy of the repo): the loader commits table by table; dbt lives on when its wrapper dies; both facts ask
  `fct_match` what was built last. All three red.
- **Not a `test_*.py` file on purpose.** It kills `valkyrie-postgres`, so it cannot run next to other tests, and it is not part of CI.

### D6.6b Four fixes after the mentor's second review (2026-12-23)
The mentor (Claude, on a second machine) reviewed slices 6.4 to 6.6 and found four faults. Each fix has a test that was red before.
- **1. "Released", but the marts were empty.** A rebuild drops the marts and loads everything again in one transaction; dbt builds
  the marts afterwards. Killed in between, `ops.status` still named the old build and said `released`. Our own two tests of that
  moment (K10) expected it, so they were wrong too. Now the rebuild notes the new load in `ops.builds` in its own transaction. From
  the moment the old marts are gone, the status says "not released".
- **2. One open transaction could stop the warehouse for everybody.** Somebody runs `select * from ops.status` and leaves the transaction
  open. Replacing a table or a view waits for that reader without a limit, and every new reader waits behind us. Three changes:
  - *A limit of 10 s* on each wait for a lock (`lock_timeout`), for the pipeline's own session and for dbt's (`PGOPTIONS`). Then the step
    ends with exit 1 and a line that says what to do and who has a transaction open. Exit 1 and not 2, because trying again helps.
  - *The files in `warehouse/sql/` only run if they changed or one of our schemas is gone.* Before, every run replaced the view
    `ops.status` by the same view, and needed that lock for nothing. The files' hash stands in the database's comment. Not in a
    table: a copy of a database gets neither its comment nor its rights, so a copy runs the files again, as it must.
  - *A dbt that takes over 10 minutes* is a failed step with its line, no longer a Python error without one.
- **3. A test looked at the whole server.** `pg_locks` shows the locks of every database, so the test for "no lock is left" was red when another test
  held one. It now asks for its own database. The other tests were checked: no second case.
- **4. The tests noticed only 29 of 39 SQL rules that the mentor broke.** The fixture has 23 matches, chosen by hand, and a rule needs a
  match in which it matters. `tests/warehouse/test_random_matches.py` makes 2,000 random matches with a fixed seed: starts, ends
  and picks missing or doubled, several patches or regions, gaps in the numbers, missing ids. They come in three loads, with a build after each.
  - *Two references, both plain Python:* matches and champion stats against `streaming/oracle_gold.py`, which verify uses against Spark;
    players against a small one written from the text of D6.2. Every column of the four tables is compared.
  - *The marts were right:* no difference after any load. The hole was in the tests, not in the SQL.
  - *Shown able to fail:* 51 rules of the SQL were broken one at a time in copies of the repo, among them the nine cases that the
    mentor named. This test alone is red for all 51. The first try gave 50: no match had an end that names no winner. That case is in now.
  - A second test counts the odd cases in the data (each at least 10 times), so a new seed cannot quietly lose one.
  - *Found on the way:* a pick without a player id makes dbt's own test `facts_have_their_dimension_rows` red. The quality gates let none
    through, so on real data that alarm is right and stays. The random test expects exactly this alarm, with exactly the right count.

### D6.7 The gate of Phase 6 (2026-12-23)
One script started the project's own commands and wrote down their exit codes (`docs/evidence/phase6/gate/steps.txt`). The gate ran twice: on `b690f7e`,
and after the second review (D6.6b) again on `d11e09a`, everything but verify.

| Part | Commit | Result |
|---|---|---|
| `make lint`; `make test-unit` in UTC and Asia/Kolkata | `d11e09a` | exit 0; 1598 passed, twice |
| `make verify LAYER=all VERIFY_ARGS="--gold"`, Postgres down | `b690f7e` | PASS in 296 s: 0 missing ids, R12 over 12 replays, R13 on gold run 27 |
| `make warehouse` on the live lake | `d11e09a` | equal to gold: 749 matches, 48 champion rows; released; 9 s |
| `make warehouse-rebuild CONFIRM=1` | `d11e09a` | the same six tables, every column (load ids left out); E1 and E2 hold; 14 s |
| `make test-warehouse` | `d11e09a` | 118 passed in 210 s |
| `make test-warehouse-kills` | `d11e09a` | 13 passed in 260 s |
| 19 planted faults in copies of the code | `d11e09a` | 19 of 19 red, each by the tests that are meant for it; 260 s |
| 51 broken SQL rules against `test_random_matches.py` | `d11e09a` | 51 of 51 red; 426 s |
| A fresh clone runs the CI job's commands, with this laptop's `.env` | `d11e09a` | exit 0; 118 passed in 232 s. The packages came from uv's cache on this laptop |
| CI on GitHub: lint and unit tests in two zones, and the warehouse job | `b690f7e` | green, run 51413595349 |
| The Spark suite on GitHub | `b690f7e` | green, 11 of 11 machines, run 51413595248 |
| CI on GitHub for `ci-red-proof-dbt`: one commit on top, `stg_events.sql` leaves late events out | `0598aff` | lint and unit tests green, the warehouse job **red**, as it must be; run 51413703634 |

- **Why verify did not run again.** It reads files of the repo only through its imports, its image and the compose file. The import graph of
  `streaming.verify_manifest` has 20 files. None of them, and nothing of the image, `docker-compose.yml` or the Makefile, is among the files that
  changed since `b690f7e` (`gate/verify-not-needed-again.txt`). The lake did not change either.
- **The list of planted faults goes from B to D.** There never was a fault C: the command that first ran the list, in slice 6.2, has A, B, D and E,
  and no note says why the letter was left out. The other letters were given already in reports, so they stay.
- **What came after the gate:** this entry, the README and the evidence, and one test (`test_lineage.py`: the README's graph against dbt's manifest).
  That test, lint and the unit tests ran on them; the rest of the gate did not.
- **One line of code after the gate, from the mentor's third review.** A run that gives up on a table in use says who has a transaction open.
  It also named autovacuum, Postgres' own cleanup, as a session without a user or a name. Nobody can close that one, and a test was red when
  it passed by. Now only sessions of clients are named. The mentor wrote this fix and its test, which is red without it, and ran lint, the unit
  tests and all 120 warehouse tests on it. CI runs them again on GitHub.
- **Why no live streaming runs here:** nothing under `streaming/`, `common/` or `simulator/` changed in Phase 6 (`git diff main --stat` on these
  folders is empty). The five live runs of 6.5 used the unchanged job. Its peak was 1.98 GiB of 3 GiB.
- **What the reviews and the live runs changed after the plan:** the five fixes of D6.3b, the four of D6.6b, and K10 (a rebuild that is killed).
- **Still open:** values that Postgres cannot store should be stopped by the quality gate, rules version 3 (Phase 5, D6.3b).
- **Actions without a known player, on the final lake:** 117 kills, 120 deaths, 254 purchases. All traced to planted bad data again, 0 left over.

## Phase 6b: anti-cheat flags

### D6b.1 Slice 6b.1: cheaters in the simulator, and manifest version 7 (2026-12-24)
- **What a cheater does** (`simulator/cheating.py`): takes over some of the kills of the own team. Only the kill's player and champion change, before
  anything is sent. Same event ids, same times, same number of events. Off by default (`cheater_fraction: 0`).
- **Chosen with hashes, not with the generator's random numbers.** Who cheats: a hash of seed and player. Which kills: a hash of seed, event id and
  player. So an honest and a dishonest run with one seed are the same but for those kills, and old seeds give the same bytes as before. A test compares
  every message of four runs with checksums taken from the code before this change.
- **`player_pool_start`** gives a run player numbers of its own. The flags add up all matches of a player, so old honest matches must not mix in.
- **Only the manifest says who cheats** (version 7, `cheating`): the settings, the cheaters' ids, how many delivered kills got another player. A
  test searches the messages for every new word.
- **"Nobody cheated" must be said.** A version 7 file without the block is refused, and so is one with `null` whose settings say that players cheat.
  Otherwise a lost block would look like an honest run, and the measuring would call every flag a false alarm.
  *Found with a planted fault:* the first test only covered a cheat run, where the second rule caught it. The honest run needed a test of its own.
- **Changed tests:** thirteen lines in seven files hold a version number. Eleven mean the writer's version and say 7 now; two mean a version that no reader
  knows yet and say 8. Nothing else in them changed. `tests/fixtures/bad_run.json` was written again with its own command: five lines, no event.
- **`streaming/` did not change.** The manifest reader is part of the Spark image, so the Spark suite must be green on GitHub before a live run (6b.5).

### D6b.1b A killed test run no longer leaves databases behind (2026-12-24)
- **Found:** three scratch databases in Postgres, all with the number of one process. By their contents and times they came from a run of
  `test_pipeline.py` that ended hard. A killed process cannot run its own clean-up.
- **Now the next run cleans up.** The name of a scratch database holds its process number. Before a test process makes its first one, it drops those
  whose process is gone.
- **What stays:** the databases of living processes, because `make test-warehouse` runs three at a time, and every name that is not exactly of this kind.
  If a number was given to a new process meanwhile, the database stays until a later run: the safe mistake.
- **Tests** (`test_leftovers.py`): a real process that is killed. Red with three planted faults: nothing is dropped; living processes' databases too;
  every name that begins with `wh_test_`.

### D6b.2 Slice 6b.2: `marts.player_flags`, a hint and not a verdict (2026-12-24)
- **The rule:** by chance each of five players gets one fifth of the team's kills. Over all matches of a player: score = (kills - expected) / standard
  deviation. A score of 4 or more is a flag. The limit is 4 and not 3, because a flag points at a person (6b plan, decision 1).
- **It cannot tell a cheater from a very good player.** So the table says `flagged` and `score`, and nothing in this project acts on it.
- **Only complete matches with ten known players count** (`staging.scored_picks`). If a pick is missing, that player's kills belong to nobody, and
  the share of the four others looks too high. Every build reports how many matches were left out.
- **Built new each time,** from all matches. A late kill or a replayed match end moves the score of all who played, and no old flag can stay by accident.
  Incremental would be faster and one more thing that can be wrong.
- **Exact numbers:** kills are added up as integers, and the formula runs in `numeric`. With floating point a score of exactly 4 could be 3.9999.
- **The limit, the least number of matches and the rule's version** stand in `dbt_project.yml`. Whoever changes the rule raises the version.
- **dbt knows nothing of the manifest.** A test searches the dbt project for its words.
- **Tests:** scores worked out by hand, three kinds of matches that must not count, a score of exactly 4, a player with two matches, and flags after
  three loads against a build from nothing. Planted faults, all red: a share of 1 in 4; incomplete matches count; an unknown player on the blue side, or on the red one, counts; built
  incrementally; more than 4 instead of 4 or more; two matches are enough; a word of the manifest in the SQL.
  *The blue side was a hole first:* the test had such a match for red only, so half of the rule could be taken out and nothing turned red.
- **Changed test:** E4 in `test_facts.py` wanted a row in every table. On the fixture lake nobody has three matches that count, so it now says that exactly
  `player_flags` is empty there. The same check with rows is in `test_player_flags.py`.
- **A sixth pick on each side** (2026-12-24): a complete match with five known players and one placeholder per team does not count either, because somebody's kills
  are missing. The rule was there (`count(*) = 2 * flag_team_size`), but no test noticed when the mentor took it out. Now the hand-written matches have such a match.

### D6b.3 Slice 6b.3: the history of flags (2026-12-24)
- **Why:** the flags are worked out again in every build. One can come, go and come back when an old match changes, and a human may have seen it in between.
  `ops.flag_changes` keeps one line for every change: load, player, on or off, score and matches before and after, rule version.
- **Written by the release step, in its own transaction,** together with the row in `ops.releases`. A build that is never released leaves no trace. A kill
  before the commit leaves neither line nor release. The same release again finds nothing that differs and adds nothing.
- **`ops.released_flags`** holds what the newest release said about every player. Without it "before" would be unknown: the table in `marts` is
  replaced in every build. Both stand in `ops`, so a rebuild keeps them.
- **The end of a player's row is a change too.** If a late second match end makes a match incomplete, a flagged player can fall under three
  matches. The flag then goes away, with an empty "after".
- **Tests:** a flag that comes with load 1, goes with late kills in load 2 and comes back with a replayed match end in load 3, with a SIGKILL inside
  the release of load 2; the reader role on the new tables after the second build. Planted faults, all red: a release without the history; the history outside the release's transaction; the
  released flags are not remembered; a rebuild that empties one of the two tables; no rights for the reader on new tables.
  *The rebuild was a hole first:* the test dropped the schemas itself instead of calling the real rebuild.

### D6b.4 Slice 6b.4: how many cheaters are found, and how many honest players are flagged (2026-12-24)
- **`tests/warehouse/measure_flags.py`** puts the simulator's events straight into a scratch database and runs the real dbt models. Then it compares the
  flags with the simulator's own list of cheaters. Only this script knows both sides.
- **Two numbers were fixed before the model existed** (6b plan, section 6), for seeds 101 to 110, limit 4, about 10 matches per player: at least 65 % of the
  cheaters found, at most 0.2 % of the honest players flagged. The limit does not move to reach them.
- **Seeds 1 to 10 are for looking, 101 to 110 for one single run.** Whoever looks at the answer while choosing the rule measures only the own choice.
- **The honest half:** in a second table 1 of 10 honest players is simply better and gets 10 % of the team's kills on top. The rule cannot know why
  somebody gets more kills.
- **"Nobody cheated" is not a success.** Without cheaters or without honest players the script says "nothing to measure" and ends with 2.
- **A cheater with fewer than three matches counts as not found.** A rule that says nothing about somebody has not found them.
- **The SQL agrees with a second calculation:** the same scores worked out in plain Python from the events of seeds 1 to 10 give the same number in all 20
  places of both tables.
- **Tests:** the two fixed numbers at their exact edges; nobody cheats; a player with too few matches, through the whole script. Planted faults, all red:
  nobody cheats and that is called reached; a player without a score counts as found.
  *The second one was a hole first:* only the counting was tested, not the step that fills it. The measurement waited until it was closed.

### D6b.4b The gate of 6b.1 to 6b.4, and the one measurement (2026-12-24)
On `7d6e1b1`. The measurement came last, after everything else was green, and ran once.

| Check | Result |
|---|---|
| Lint; unit tests in UTC and in Kolkata time | ok; 1618 passed in both |
| `make test-warehouse` | 139 passed |
| `make test-warehouse-kills` | 13 of 13 healed |
| Planted faults | 19 of 19 red (flags, history, measuring, clean-up), 7 of 7 red (simulator, manifest) |

**Seeds 101 to 110, about 10 matches per player, 53,799 events.** Wanted: at least 65 % found, at most 0.2 % of the honest players flagged. **Reached.**

| Score at least | Cheaters found | Honest players flagged |
|---|---|---|
| 3 | 111 of 120 (92.5 %) | 2 of 1,880 (0.11 %) |
| **4 (the limit)** | **91 of 120 (75.8 %)** | **0 of 1,880** |
| 5 | 63 of 120 (52.5 %) | 0 of 1,880 |

**The same seeds, 1 of 10 honest players is simply better, about 20 matches per player, 107,847 events:**

| Score at least | Cheaters found | Ordinary honest players flagged | Better honest players flagged |
|---|---|---|---|
| 3 | 120 of 120 | 1 of 1,697 | 12 of 183 (6.6 %) |
| **4 (the limit)** | **119 of 120 (99.2 %)** | **0 of 1,697** | **3 of 183 (1.6 %)** |
| 5 | 112 of 120 (93.3 %) | 0 of 1,697 | 1 of 183 |

- **The second table is the important one.** Three honest players are flagged only because they are good. That is why a flag is a hint for a human.
- **"0 of 1,880" does not mean "never".** With 0 cases in 1,880, up to about 0.16 % would still fit (the "rule of three": 3 divided by 1,880).
- **What this proves:** that the measuring works, from the simulator through the real SQL. Our cheaters and our honest players are invented by the same author, so
  it says nothing about how the rule would do in a real game.
- **What was missing then:** a run through Kafka, Spark and gold. It is D6b.5.

### D6b.5 Slice 6b.5: one live run, with every row written down before it (2026-12-24)
- **The question:** do the flags come out the same when the events go through Kafka, Spark, Delta and gold? So far they were tested in scratch databases only.
- **The forecast came first** (14:46:40 UTC; the first message was sent at 14:47:20): the run's own events, put next to the live lake's events in a scratch database, and
  the real dbt models over both. Its checksum was noted before sending: `aac7a7bc42175d58`...
- **Why the forecast can be exact:** seed 611 gives the same matches, players and kills at any time; only the clock times differ, and the score does not use them. The run
  was sent while the job was stopped. So it was one batch, and no event of it could be late.

| | Before | Forecast | Found |
|---|---|---|---|
| Kafka, all messages ever sent; bronze | 18,134 | 23,506 | 23,506 |
| Silver | 15,446 | 20,818 | 20,818 |
| Late events; dead letters | 1,697; 1,059 | the same | the same |
| `gold.match_results`, `marts.fct_match` | 749 | 949 | 949 |
| `marts.fct_player_match` | 3,357 | 5,357 | 5,357 |
| `marts.player_flags` | 0 | 228 | 228, no row different |
| `ops.flag_changes` | 0 | 5 | 5 |

- **Against the manifest:** 5 of 8 cheaters flagged, 0 of 192 honest players. That is less than the 75.8 % of the measurement, and with 8 cheaters it says little: the
  three who were missed scored 2.8, 3.0 and 3.8, and the limit is 4. The limit stays.
- **"Before: 0" for `player_flags`:** the live warehouse was built by Phase 6's code, which has no such table. 28 of the 228 rows belong to older players; none is flagged.
- **`make verify LAYER=all VERIFY_ARGS=--gold` with Postgres stopped: PASS.** 5,372 of 5,372 ids found, 0 twice, 0 late; every rule green but R15, which is about bad copies, and this run sent
  none. The lake was backed up before (16,273 files, every checksum compared).
- **What this does not show:** the forecast uses the same SQL as the live run. A rule that is calculated wrongly would be wrong in both. That side is covered by D6b.2 and D6b.4.

**The final gate, at `94abaaf`:**

| Check | Result |
|---|---|
| Lint; unit tests in UTC and in Kolkata time | ok; 1618 passed in both |
| `make test-warehouse` | 140 passed |
| `make test-warehouse-kills` | 13 of 13 healed |
| Planted faults | 20 of 20 red (flags, history, measuring, clean-up), 7 of 7 red (simulator, manifest) |

## Phase 7: Airflow runs the batch steps

### D7.0 The questions before Airflow (2026-12-24)
Tried with Airflow 3.4.1 and a throwaway Postgres, before anything was built. No answer changed one of the plan's seven decisions.

| Question | Answer |
|---|---|
| Where does it run? | In a Python environment of its own (`.venv-airflow`), as dbt does. In containers it would need the Docker socket to start our commands, and who has that socket is root on the laptop |
| Memory of the three processes | 581 MiB idle, 703 MiB while a small task runs. The limit is 1.5 GiB, so all parts together may take 8.0 GiB of WSL's 10.7 |
| Does the memory limit kill? | Only with `MemorySwapMax=0`. Without that line a process that takes 2 GB moves to disk and lives on |
| A task's command takes too much | It is killed and the task fails. By default systemd then starts the whole scheduler again; with `OOMPolicy=continue` only the command dies |
| The scheduler gets SIGKILL | The running command is gone within 1.5 s (`setpriv --pdeathsig`), the scheduler is back after 5 s, and the task is tried again |
| Postgres is killed | Scheduler and Dag processor end and are started again; all healthy without help |
| Connections to Postgres | 3 idle, 4 during a task; at most 15 |
| Does it contact anybody? | Nothing seen in one look at the open connections during a task, with the usage statistics switched off |

- **Honest sentence:** for one pipeline on one laptop a systemd timer would be enough. Airflow is here because a team with many pipelines needs one place to
  see them, and because a killed run then shows which step it was.

### D7.1 Slice 7.1: Airflow starts and stops (2026-12-24)
- **Three services of the user's own systemd, in one slice** (`airflow/service.py`): scheduler, Dag processor, API server with the page. A scope was the
  other way: there one process over the limit ends all of it, and nothing starts it again. A service comes back by itself.
- **The limits stand on the slice,** so they cover the three services and every task's command together: `MemoryMax=1536M`, `MemorySwapMax=0`.
- **It runs while WSL has an open session of yours.** When the last one ends, systemd may end the services too. "Linger" would change that, and
  it stays off: nothing should run on this laptop that nobody started. The next `make airflow-up` goes on where it stopped.
- **The page answers on 127.0.0.1 only,** with one login. Airflow makes a password on its first start and prints it into its log, so the script makes it
  before. All secrets are in a folder outside the repo, for the owner only (mode 600), and on no command line.
- **The metadata database is `airflow` in our Postgres,** with a login of its own that nobody gave a right in the warehouse. `max_connections` goes from 20 to 40.
- **141 packages, pinned with checksums.** The installer refuses a package whose content differs from the one that was tried here.
- **The script runs as `python -m airflow.service` with the repo's `.venv`.** Our folder has the same name as the package. That works because the package is
  in `.venv-airflow` only, and because our folder has no `__init__.py`; a test holds that.
- **Checked for real, up and down twice** (18 s to start, 2 s to stop): the page listens on 127.0.0.1 only, and the laptop's other address is refused; the limits stand;
  no secret is in a command line or in the journal; Airflow's login can read no table of the warehouse; the second start keeps all secrets; `up` while it is up
  changes nothing; after `stop` no process is left. 565 MiB idle, 3 connections.
- **Planted faults, all red:** the page open to the network; no swap limit; a password on a command line; no page password made before the first start.

### D7.2 Slice 7.2: the DAG `gold_warehouse` (2026-12-24)
- **Five tasks in one line:** gold, load, build, compare, release. Each starts one command that also works without Airflow. Airflow adds the order, the tries,
  the history and the page. **It adds no correctness:** the commands refuse, repeat safely and hold their own locks, as before. Nothing under
  `streaming/`, `common/`, `simulator/` or `warehouse/` changed for it.
- **Not `make`, but the command behind it.** `make` ends with 2 for every failed command, so "failed" and "refused" look the same. A test compares the tasks'
  commands with what the make targets run.
- **One helper runs them all** (`airflow/dags/commands.py`) and translates the exit code: 0 is done; 2 is a refusal and never tried again, because the
  answer would be the same; everything else may heal and is tried again.
- **Tries:** gold 1 more (since D7.2c: 2), load, build and release 2 more, compare none: the same tables against the same gold give the same answer. (Compare: changed in D7.2b.)
- **A command dies with its task** (`setpriv --pdeathsig KILL`). Otherwise the next try would meet the one before.
- **Release waits for compare,** and if somebody starts release alone, our own command refuses. Two locks, and the second one is ours.
- **The day of a run has no meaning for the data.** A run always takes the newest cut, because late events change old matches. The DAG's page says so.
- **Paused until you start it,** one run at a time. **Switching it on starts one run at once,** the last 03:00 that was missed, also with `catchup=False`; earlier ones are not
  made up for. Found in a test, see WHAT_BROKE.
- **Gold refuses if the other steps read another lake** (`VALKYRIE_LAKE`): gold is always made on the live lake, so the steps would not belong together.
- **The gold task does not build the Spark image,** which `make gold` does first. After a change in the code, run `make spark-image` or `make gold` once.
- **Tests:** the helper without Airflow; the DAG file with Airflow but without a scheduler (also in CI); and two real runs (`make test-airflow-runs`) on the fixture
  lake in a scratch database, with an Airflow database, folder and port of their own. There the gold step is marked as done by hand, because it knows only the live lake.
- **Real runs, 81 s in all:** two runs release two loads after each other. Then the first run's build again: refused, **one** try, no row changed. Then a row of the marts is
  changed between build and compare: compare fails once, release never starts, and `ops.status` says "not released".
- **Planted faults, all red:** 15 against the fast tests, and two against the real Airflow: a refusal that is tried again, and a release that always runs. In the second
  one Airflow did start the release, and our own command refused it: the second lock holds.

### D7.2b A busy lock is not a refusal (2026-12-24)
- **What the mentor found, with a real Airflow:** a human's run held the warehouse for 20 s when the DAG's load started. Load ended with 2, "refused", was never tried again, and
  the whole run was lost. But 2 means "trying again cannot help", and here it can.
- **Now exit 1 and status "busy"** for: another warehouse run at work; a killed run that still has sessions in Postgres; another load; gold's lease while its run or its container
  lives; the writer lease of a replay that lives. The commands still never wait for the other one, and still do nothing.
- **Still exit 2:** the lease of a crashed replay, an old build, and everything else. Somebody has to act first, or the answer would stay the same.
- **"Lives" must be proven:** the lease's pid runs on this host, or a container of its service runs. A lease from another host, or one that cannot be read, stays a refusal: nobody
  knows whether waiting would ever help. A lease that vanishes while we look belonged to a run that has just ended, so that is busy.
- **Compare may be tried again now (2 more), but never after a difference.** With no second try, a human at work at that moment would still have cost the whole run.
- **Not covered:** a run that is busy for longer than all three tries (over 2 minutes for the warehouse's steps) still loses the DAG's run. The next one heals it.

### D7.2c A task that ends early ends everything it started (2026-12-24)
- **What the mentor found:** the time limit killed only the command. With gold its container went on working, the next try found the lease held, and nobody stopped the container.
- **The command and all it starts are one process group.** At the limit, or when Airflow ends the task early: SIGTERM to all of them, SIGKILL to what is left after 30 s. Airflow
  signals only the task's own group, so the task passes the signal on. Airflow's own limit is 60 s later than ours, which leaves time for the 30 s.
- **From the bottom up, not all at once.** Measured with Docker 29.9.3 and Compose 5.7.0: if `docker` and its child `docker compose run` get SIGTERM together, `docker` cuts off the
  child, and the container works on. If only the child gets it, the container is gone after 0.4 s. So a process gets SIGTERM when none of its children runs any more.
- **A child that keeps the output open delays nothing.** The output is read in a thread of its own. Before, a limit of 2 s came after 12 s.
- **Gold gets 2 more tries instead of 1,** because the first one after a kill may only find that the old container is still at work.
- **Not solved here: SIGKILL of the task.** Nobody is left to tell the container, and `make airflow-stop` during gold has the same effect, because systemd signals all processes at once.
  Solved in D7.4b.
- **"Not healthy" says what goes on:** when `make airflow-up` gives up waiting, systemd still starts each service again every 5 s. The message now says so, and names `make airflow-stop`.
- **Tests:** the group without Docker, and three with the real wrapper, the real leases and a real container that only sleeps (`tests/airflow/gold_container.py`, part of
  `make test-airflow-runs`). **Planted faults, all 14 red** (with those of D7.2b), among them: SIGTERM to all at once; no group; the signal not passed on; no SIGKILL.

### D7.3 Slice 7.3: the kills, on a real Airflow (2026-12-24)
- **`make test-airflow-kills`:** 17 cases (18 since D7.3b), about 31 min, on the test lake with a warehouse and an Airflow of its own. After each one: the marts equal the ones of an undisturbed build, row by
  row; one row per load; `ops.status` says "released" for the right build, and said "not released" in between; and a watcher that looked every 0.1 s never saw two builds at once.
- **Nothing had to be repaired by hand.** What was killed, and how long until the run had ended well:

| What is killed, in the middle of a build | What is left of the try | Tries | Healed after |
|---|---|---|---|
| Airflow's supervisor of the task | nothing after 0.1 s | 2 | 70.9 s |
| the task's process | nothing after 0.1 s | 2 | 71.5 s |
| our command | nothing after 0.6 s | 2 | 72.1 s |
| dbt | nothing after 0.6 s | 2 | 72.0 s |
| the scheduler, during the load | nothing after 0.1 s; a new scheduler after 20 s | 2 | 74.7 s |
| Postgres, away for 43 s | nothing | 2 | 11.7 s |
| sleep for 90 s, all wake together | the old build ends, then the next try starts | 2 | 12.6 s |
| sleep for 90 s, the task wakes later | Airflow has given the try up; nothing 0.9 s after it woke | 2 | 72.0 s |
| everything at once (power cut), then the start commands: 29 s | nothing | 2 | 42.3 s |

  60 s of each "72 s" are our pause between two tries. There is no pause when the try could not report its own end (Postgres, sleep, power cut): then Airflow finds the lost task and starts
  it again at once. It counts as lost when its scheduler has been silent for 30 s, and Airflow looks every 30 s. So a power cut takes up to 30 s longer.

- **Two gaps in Airflow, closed by us:**
  - *Nothing ties a task to the process that watches over it.* When the watcher ("supervisor") is killed, the task and our build work on, unseen, next to the next try. Our lock would turn that
    one away. Now the task asks the kernel to be killed with its parent (`die_with_parent`), as our commands already do with `setpriv`.
  - *A new scheduler finds the tasks of a dead one only through one check, and that comes every 300 s.* Its first look, at its start, finds nothing if the old scheduler was alive less than
    30 s ago. That is so when only the scheduler dies and systemd starts it after 5 s. `ORPHANED_TASKS_CHECK_INTERVAL` is 30 now. (After a real power cut the start takes longer, and the first
    look finds them.)
- **One gap between Airflow and systemd:** Airflow's idle workers ignore SIGTERM. After a kill of the scheduler alone, systemd waited its default 90 s for them before it started a new one.
  `TimeoutStopSec=15` now.
- **Two checks of Airflow, two jobs.** The heartbeat limit (60 s here, 300 by default) finds a task that hangs, but only one of the same scheduler. The check for lost tasks finds those of a
  dead scheduler. **After sleep both fire in the same second,** because the scheduler was silent too and calls itself dead. If the second one comes first, the next try starts next to the old
  build. Our lock turns it away as "busy", and the third try heals. So sleep can use up all three tries of a step (seen twice). Before D7.2b, "busy" would have cost the run here.
- **P12, a human in between.** `make warehouse` by hand next to a DAG run:

| The human runs load to release | Who is turned away | Exit code | What the page shows |
|---|---|---|---|
| while a step runs | the human | 1, busy | the run succeeds, nothing to see |
| between two steps, no newer gold run | nobody | 0 | the run succeeds; the same load is released twice |
| between two steps, with a newer gold run | the DAG's build, one try | 2, refused | build failed, compare and release "upstream failed". Right: the human's newer release stays |
| and is still at work when the next step starts | the DAG's step | 1, busy | "up for retry", then success after 60 s |

- **What it does not show:** gold's step is not killed here, because it needs Spark and the live lake (its container: D7.2c). And "sleep" is SIGSTOP and `docker pause`: the clocks go on, as they do
  for a program on a laptop that slept, but it is no real standby.
- **Planted faults, all 7 red:** no `setpriv`; `max_active_runs=2`; exit 2 treated like exit 1; the heartbeat limit back at Airflow's default; and three that show Airflow without what we
  closed here: the task not tied to its supervisor, 300 s between two looks for lost tasks, systemd's 90 s.

### D7.3b A task waits for Airflow's API server (2026-12-24)
- **What happened:** the third full run of the kills was red in P11, the power cut. The run healed, but in three tries instead of two, and three is all there are.
- **Why:** a task asks Airflow's API server before it starts our command. After a start the scheduler is ready first and finds the lost task at once; the port of the API server opens about 5 s later,
  and its first answers are slow. With the default of 5 requests a task gives up after 5 to 12 s when the port is closed. In the first two runs it was just fast enough.
- **Now 10 requests** (`EXECUTION_API_RETRIES`). The pauses between them grow, so a task goes on asking for 85 s or more. It helps in the same way when Postgres comes back late.
- **Alternative, not taken:** start the scheduler only when the API server answers. That would cover `make airflow-up`, but not a restart by systemd.
- **A case of its own, P11c:** the port stays closed for 25 s after the scheduler is there. So the task always meets a closed port, not only by bad luck. Exactly two tries are demanded, and
  that is what it took: well again 39 s after the server was allowed to start.
- **Planted fault:** back to 5 requests: red, with `failed, failed, success`.

### D7.4 Slice 7.4, first half: a step of the DAG and `make verify` never run side by side (2026-12-24)
- **Why:** the limits of verify (2.5 GiB), gold (2), Kafka and the streaming job (4), Postgres and Airflow (2) add up to 10.5 GiB. WSL has 10.7 in all, and our line is 8.0. The kernel would
  kill somebody.
- **One lock file for the laptop** (`~/.local/state/valkyrie/heavy.lock`), not one per checkout: they share the memory. The DAG's steps share it, verify wants it alone (`flock`).
- **A running step makes verify refuse** at once: exit 2, with the reason. A human stands there and can try again.
- **A running verify makes the next step wait,** 15 minutes at most, and the task's log says so. It does not end "busy", because verify takes about 5 minutes on the live lake, longer
  than all tries together. After 15 minutes it is "failed", which is tried again.
- **For verify Postgres should be stopped, and then Airflow does nothing anyway,** because its own database is there. The lock is for the day somebody forgets that.
- **The kernel frees the lock when its holder dies,** also after SIGKILL. No file has to be cleaned up.
- **What it does not cover:** (1) if the task or verify's `docker compose run` is killed with SIGKILL, the lock is free although the container may still work; (2) the chaos and
  smoke scripts call verify's module themselves, without `make`, and do not ask for the lock. Both need Airflow to be stopped, as their instructions say.
- **Tests:** the real `make verify` with a stand-in for its Spark container, and once with a real Airflow (P9, in `make test-airflow-runs`): the load waits until verify has ended, and
  verify is refused while the build runs. No live run yet: that is 7.4's second half.
- **Planted faults, all red:** verify does not ask; verify does not hold the lock; another path in the Makefile; a step refuses instead of waiting; steps want the lock alone; the
  DAG does not take it (this one with a real Airflow).

### D7.4b A dead gold run's container is stopped by whoever comes next (2026-12-24)
- **The gap** (D7.2c): after a SIGKILL of the gold task its container works on, and nobody waits for it any more. The next try was "busy" and spent itself.
- **The rule, in `e2e/gold_run.py`:** a try that finds the gold lease held looks at its owner. Is that process dead, on this laptop? Then it stops the container of exactly that run, takes the
  lease over and does the work. Delta commits a table whole or not at all, and gold goes on with a run that was left in the middle (D3.2), so stopping it loses nothing.
- **"Exactly that run":** each container carries the token of its run as a label (`valkyrie.gold.token`). The lease names the same token. The container of any other run is left alone, and
  then the answer is still "busy".
- **A run that lives, or that belongs to another host, is never touched.** Not being able to see somebody is no proof that they are dead.
- **`make airflow-stop` does the same at its end,** when its tasks are surely dead. So no container is left behind. A `make gold` that a human started lives, so it goes on.
- **It also holds for `make gold` by hand,** because the rule sits in the wrapper and not in the DAG.
- **Alternative, not taken:** a small guard process inside the container that notices when the client is gone. It would act at once, but it is one more thing that can break, in a container that works
  well today.
- **One gap was left:** after a restart of the laptop another process may have the dead owner's number. Closed in D7.4c.
- **Tests:** three without Docker; three with a real container that only sleeps and the real wrapper. One changed expectation: the try after a killed one is no longer "busy", it does its work.
- **Planted faults:** all 7 red. A run that lives is stopped too; a run on another host is stopped too; `make gold` does not pass the rule on; the container has no label; any gold container is
  stopped; the next try does not stop it; `make airflow-stop` does not look.

### D7.4c A lease knows its owner by more than a number (2026-12-24)
- **What the mentor found:** a lease named its owner only by the process number. After a power cut the numbers start again from the bottom, so a stranger can have the old one. A gold lease from
  yesterday then said "busy, that run is at work", every night, until a human helped. The same held for the lease of a crashed replay.
- **Two more facts in the lease:** the boot (`/proc/sys/kernel/random/boot_id`; Linux makes a new one at every start) and the start of the process (field 22 of `/proc/<pid>/stat`). The owner is
  alive only if the number, the boot and the start all fit (`owner_alive` in `streaming/lease.py`). The boot catches a restart, the start catches a number that was given out again without one.
- **Only a contradiction proves a death.** An older lease does not have the two facts, and it is judged as before. The same goes for a `/proc` that cannot be read. A wrong "alive" costs a night,
  a wrong "dead" could cost two writers at once.
- **One rule for all leases:** the takeover (gold, replay, maintenance), "busy or refused", and stopping a dead run's container all ask `owner_alive`.
- **`streaming/lease.py` is part of the Spark image,** so there is a new one. The jobs in the containers only read who holds the lease; what they do is unchanged.
- **Not changed:** an owner that has ended, but whose parent never asked how (a zombie), still counts as alive, because all three facts fit. On this laptop systemd clears such entries away at once.
- **Changed expectation:** one test lists the exact content of the lease file. It has two more entries now.
- **Planted faults, all 11 red.** One stayed green at first: the lease of a crashed replay had no test with a stranger. It has one now.

### D7.5 Slices 7.4 and 7.5: the DAG on the live lake (2026-12-24)
- **The question:** do the five steps do under Airflow on the real data what they did on the test lake? Expected numbers were written down before each run, from silver and late themselves.
- **Before:** Airflow off, a backup of the lake (16,329 files, every checksum compared twice).

| Run | What happened | Tries | Every number as written down |
|---|---|---|---|
| 1. The DAG is switched on | one run started at once, for the last 03:00 UTC; gold had nothing new | one each | yes; build 14 released |
| 2. By hand | the same again | one each | yes; build 15 released |
| 3. By hand, SIGKILL for gold's task 25 s into gold's work | see below | gold two, the others one | yes; gold run 31, load 11, build 16 released |

- **After each run:** every live event of the lake is in the warehouse, one row per load, both tables equal gold in every column, the marts equal a build from nothing in another database, and no
  session or lock is left (E1 to E5).
- **Between 2 and 3** ran `make smoke-gold` and `make smoke-faults --point replay_after_start`, once each, both PASS. They use the changed lease (D7.4c), and they brought the new events that gave
  run 3 something to do. That is why they came before it and not after it: without new events gold only says "up to date".
- **The kill:** the task and its wrapper were gone after 0.1 s. The container worked on, because it is Docker's, and ended by itself after 42 s. The next try took the dead run's lease over, found
  the work done and said "up to date". One new gold run, not two. From the kill to the release: 3 min 47 s, 2 min of them our pause between two tries of gold.
- **So the live run did not show the stopping of a container** (D7.4b): gold was done before the next try came. That is shown with a stand-in container only.
- **What was not as expected:** (1) gold with nothing new takes 35 to 49 s, not seconds, because it starts Spark to find that out. (2) Airflow called the killed try failed only when the container
  had ended. Our command had inherited the task's channel to Airflow, its standard input. **It has an empty input now** (`stdin=DEVNULL` in `run_command`, see WHAT_BROKE), with two tests that were
  red before. This one line came after the live runs; the full gate ran again on it, the live runs did not.
- **`make verify LAYER=all VERIFY_ARGS=--gold` at the end, with Airflow and Postgres stopped: PASS.** Two rules about late events and the one about bad copies are "not checkable" for this
  manifest: the smoke run sends bad data on purpose, and no bad copies.
- **The DAG is off.** It is the owner's switch, and it starts one run at once.

**The final gate, at `9dc9c56`:** lint; 1678 unit tests in UTC and in Kolkata time; 14 DAG tests; 146 warehouse tests; 9 real DAG runs; all 18 kills in one go (29 min), each in the tries that were
written down; a fresh clone with the README's commands only (its Python packages came from this laptop's cache). The lease's four Spark test files (48 passed) ran at `0f2edde`; nothing under `streaming/` changed after it.

## Phase 8: monitoring, SLOs and alerts

### D8.0 Slice 8.0: the questions before, answered on the running system (2026-12-24)
- **Memory:** 325 MiB at most over 10 minutes for all five containers, 210 without Grafana. The limit was 1.1 GiB.
- **Can Prometheus reach everything?** Yes: our exporter, and Spark's own page while the job runs. The number for the heap is called `metrics_executor_JVMHeapMemory_bytes`.
- **Do the numbers agree with other readers?** 17 of 17, against Kafka's own tool, the Delta logs read a second way, `ops.status` and `make verify`. Open dead letters: 565, counted once more by hand.
- **Does it write anything?** In 13 minutes none of 153,229 files under `data/` and none of 16 tables changed. The comparison finds one planted file and one planted row.
- **The quiet run:** 20 minutes with everything at once (Kafka, the job, Postgres, Airflow, one DAG run with new events). No alert fired. 4.41 GiB were used at the peak; the limits add up to 8.6 GiB, the
  approved line. No message waited longer than 30 s. Gold took 150 s next to the job, and 45 s alone.

### D8.1 Slice 8.1: the exporter, the sampler and the login (2026-12-24)
- **One question behind all of it: does a number say what it seems to say?** So a number that is not known is left out, never written as 0. Without Kafka there is no lag, instead of "lag 0".
- **The exporter** (`monitoring/exporter`) turns our own files and tables into numbers when Prometheus asks, every 15 s. Six sources: Kafka's end offsets, the job's status files, the Delta logs,
  gold's runs, the warehouse's `ops` tables, and the laptop. One that fails is named (`valkyrie_source_up`), and the others are still served.
- **It follows the Delta logs instead of reading them again:** the first answer takes about 3 s, every later one 0.06 s. A gap in a log, a half-written commit or a table that was made again is an
  error, not a guess.
- **`oldest_waiting_seconds` is the freshness number:** since when the oldest message waits that silver, not only bronze, has not read. It is counted from the first scrape that saw it, so it is up
  to 15 s too low, and it starts again when the exporter does.
- **The sampler** (`monitoring/sampler.py`) runs on the laptop itself, as a user service like Airflow's. It sees what no container can: Docker, systemd, the lease's owner, drive C:. It writes one
  file with the time in it. A file older than a minute counts as silence, because a dead sampler leaves one that looks fine.
- **"Should run" is a marker:** `make spark-up` writes "yes" in `~/.local/state/valkyrie/expected`, `make spark-stop` writes "no". A job that somebody stopped is no fault. A job that ended is one.
- **The login `monitor`** is a member of `reader` (Phase 6): marts and ops, never raw. Two locks against writing: no right to it, and read-only sessions. A session can switch the second one off, so
  every planted write in the tests does that first. Its password is in a file with mode 0600 and reaches the container as a file, because `docker inspect` shows every variable.
- **No player's id leaves the database.** Flags are only counted (decision 7A).
- **The dashboard shows the last word of `make verify`,** so the target writes it down: 0 or 1 with the time, and nothing for a refusal. At first a unit test wrote it too: it runs the real target with
  a stand-in, and the owner's page said "passed" though nobody had verified anything. Each test has a state folder of its own now.
- **Planted faults:** 24 of 24 red. Two stayed green at first (a broker that falls silent after an answer; a gold run that has begun and is not finished). Both have a test now.

### D8.2 Slice 8.2: 13 alerts (2026-12-24)
- **Prometheus 3.13.7** (long-term support until 2027-07-31), Alertmanager 0.35.1, both pinned by digest. Every port is open on this laptop only.
- **Alerts go into a file,** one line per alert and change (`monitoring/alert_log.py`). Mail or chat would need somebody's address and password in the repo. The receiver is a container of its own:
  inside the exporter it could never report that the exporter is down.
- **Each rule has three cases with planted numbers** (`make test-alerts`, and in CI): it fires and not too early, it stays quiet, it clears. A case always asks for ALL alerts, so it also shows that
  no other one fires.
- **What a rule may not do:** fire because somebody stopped a service on purpose. Postgres is stopped for every verify, so its silence is no alert, but a Postgres that answers and refuses the
  exporter is (`MonitoringBlind`).
- **`DeadLetters` watches the increase, not the sum:** the 1,059 old dead letters would fire for ever.
- **For the SLO "Fresh" a minute without a number is a bad minute.** Otherwise a dead exporter would make the number better.
- **Planted faults:** 26 broken rules, each turns its own cases red. One fault broke the file itself at first, so everything was red and it proved nothing; it was corrected.

### D8.3 Slice 8.3: four dashboards (2026-12-24)
- **Grafana 12.4.18,** support until 2027-05-24. The newest patch of 13.0 would have ended on 2027-01-09. It has a compose profile of its own (`make grafana-up`), because the alerts do not need it.
- **No login and no admin:** everybody who can open the page, so only this laptop, may look, and nobody can change anything.
- **The files are made by a short program** (`monitoring/grafana/make_dashboards.py`), because Grafana's own files are 60 kB and cannot be reviewed. A unit test fails if somebody changed only one of
  the two, or if a panel asks for a number that nothing gives.
- **Every question of every panel is read by Prometheus' own tool** (`panels.yml`, in `make test-alerts` and in CI). The first look at the running dashboards showed why: one panel used a function that
  Prometheus has switched off, and the test had only checked the names of the numbers.
- **A valid question can still have no answer.** "Memory of everything together" was empty whenever Airflow ran: one half had labels, the other had none, so they never met. Panels that combine several
  numbers are now calculated on planted ones (`panels_test.yml`), and that one is red with the old question.
- **Grey is for "nothing to say":** a promise about a job that was stopped all the time is not missed.
- **A colour never stands alone:** states are words on a colour, and lines have fixed colours that colour-blind readers can tell apart.

### D8.4 Slice 8.4: the alerts against real faults (2026-12-24)
`make smoke-alerts POINT=...` breaks one thing in the running pipeline and asks Prometheus and the alert file, not a screen. An alert counts as proven only if it was quiet for 10 minutes before, the fault has
its own evidence, it fired within its waiting time plus 60 s, it cleared after the repair, both sources agree, and no unexpected alert fired. One run each, so "1 of 1" and no rate.

| Alert | Real fault | Fired after (of that by design) | Cleared after the repair |
|---|---|---|---|
| `PostgresDown` | SIGKILL | 84 s (60) | 16 s |
| `JobDown` | SIGKILL | 93 s (60) | 20 s |
| `KafkaDown` | broker stopped | 76 s (60) | 14 s |
| `DataNotFresh` | the job gets 3 % of one processor | 209 s (180) | 56 s |
| `DeadLetters` | a run with bad data | 3 s (0) | 587 s: it looks back 10 minutes |
| `StaleLease` | SIGKILL for a replay that holds the lease | 631 s (600) | at once, by the same replay again |
| `TopicRecreated` | the scratch topic deleted and made again | 18 s (0) | 24 s |
| `AirflowDown` | all of Airflow killed, no restart | 145 s (120) | 22 s |
| `MonitoringBlind` | the exporter stopped | 89 s (60) | 24 s |
| `ManyLateEvents` | `make sim-late` | **not proven** | |
| `NotReleased` | a wrong row between build and compare | **not proven** | |

- **9 of 13 alerts are proven on a real fault.** In these nine runs no other alert fired.
- **`ManyLateEvents`:** the fault of the plan cannot reach the rule. It makes about 6 % of the events later than the watermark, and the rule asks for more than 10 %. The fault was not changed after the result.
- **`NotReleased`:** the fault never happened, because the script called two warehouse steps without the load's number. It is corrected and tested with a stand-in, and not run live again, because an error in
  committed code is a STOP. The rule itself is tested with planted numbers.
- **`JobMemoryHigh` and `DiskLow`** were never planned on a real fault: nobody fills this disk, and an out-of-memory kill is not wanted on the live lake (decision 8A).
- **An expectation corrected afterwards:** without Kafka the job ends too (D4.8). `JobDown` is now expected beside `KafkaDown`, and the repair starts the job again. In the run itself `JobDown` came only after that
  point had ended, and was right.
- **Four points were started twice,** because the first time they refused to begin (the job or Airflow was not seen running). A refusal does nothing to the system, so it is no try.
- The faults ran at `46206dc`. Later commits changed the script's `KafkaDown` and `NotReleased` parts and one panel; no rule, no exporter and nothing of the pipeline.
- **Afterwards `make verify` over the whole lake passed** (`LAYER=all --gold --all-replays`): nothing lost, nothing double. The four numbers for rows (on time, late, rejected, seen before) add up to Kafka's 24,240
  messages.
### D8.5 Slice 8.5: two hours at normal pace with three kills (2026-12-24)
`make soak`: 1,568 events of 240 matches in 121 minutes, seed 8500, SIGKILL for the job at the minutes 17.1, 75.2 and 98.1. The targets are from 2026-12-22, before anything was measured. None was changed.

| Promise | Target | Measured | Result |
|---|---|---|---|
| Fresh | no message waits over 120 s in 99 % of the time | 100 % of 487 looks; the longest wait was 90 s | met |
| Recovers | nothing waits 180 s after the restart, in 95 % of the kills | 188, 242 and 98 s: 1 of 3 | **missed** |
| Clean | 0 refused rows, because the data is valid | 0 | met |
| Within memory | the job stays under 2.8 GiB (limit 3) | highest 2.891 GiB; over the line in 11 % of the looks | **missed** |
| Released | a gold run is released within 30 min | nothing to measure: no gold run ended in these two hours | **not judged**, although the program says "met" |

- **Nothing lost, nothing double.** 1,568 sent, 1,568 more rows in silver (21,469 to 23,037), and every id found once. `make verify LAYER=all` with this run's manifest, `--gold --all-replays`, passed. No out-of-memory kill.
- **The first kill hit the worst moment by chance.** Batch 567 had written its 3 rows into silver, but not yet its note about them. The next try read the same 3 again, found them there and inserted none (D2.3). The dashboard counts them as
  "seen before", so it says 1,565 on time and 3 seen before.
- **"Recovers" asks a poor question, and that is my mistake.** I wrote "nothing waits" into the program. But events come all the time, so nothing waits in only 16 % of the looks. The same measurement from 380 moments
  *without* a kill needs more than 180 s in 7 % of them, 360 s at most. The backlog of each kill was gone after 90 to 95 s, but this reading was chosen after the run, so it does not count, and the promise stays missed. A better
  question ("back under one batch's wait") is for the owner, and only for the next run.
- **"Within memory" is a real miss.** The job reached 2.6 to 2.8 GiB within 10 to 20 minutes of steady work after every start, and stood 0.11 GiB below its limit once. Its heap filled to about 1.47 of 1.5 GiB; the rest, about
  1.4, lies outside. In 58 minutes without a restart it went up and down between 2.0 and 2.85 and did not clearly grow, but 58 minutes cannot rule a slow growth out. The highest before was 2.705 (D4.8), in rounds with short runs. I had expected 1.5 to 2.3.
- **`JobMemoryHigh` fired three times, on a real high for once** (22:04, 22:22 and 22:45 UTC), and each time cleared by itself or by the kill. It was not a planned fault, so it is no proof in the sense of D8.4, but it is not only
  planted numbers any more. No other alert fired; `JobDown` waits 60 s and the job was back in 4 s.
- **Not done about it here:** more memory or a smaller heap would change what was measured. It comes first in the next phase, because Phase 5 adds a module to this same job.
### D8.6 Slice 8.6: the final gate, and what the fresh clone did to the monitoring (2026-12-24)
- **Gate at `f42a811`: green** (README, "The final gate (Phase 8)"). The Spark suite and the 18 kills of Phase 7 did not run again, because nothing that they use has changed. The nine tests with real DAG runs did: one of them calls
  the real `make verify`, and Phase 8 changed that command.
- **The fresh clone at `961498e`: green,** with the commands of the README only. `make monitor-status` said "source job: SILENT" there, and `MonitoringBlind` fired. Right: a new folder has no job.
- **But the clone wrote into the real history.** Containers and volumes have fixed names, so that there is only one Kafka and one Postgres on this laptop, whatever the folder. Prometheus is one of them. For 75 seconds it noted the clone's
  empty lake: refused messages 1,216, 0, 1,216. When the real folder was back, `DeadLetters` took the last step for 1,216 new ones: a false alarm.
- **Checked by a prediction:** if that is the reason, it clears by itself 10 minutes after the last step, at 23:56:10 UTC. It ended at 23:55:20. The reason holds, my time was 50 s wrong: what counts is the clone's last "0", noted at 23:45:20, and not the step after it.
- **Not changed.** Only somebody who starts the monitoring from a second folder sees this. A name of its own per folder would allow two Prometheus on the same port. It stands in the README's limits.
- **`make monitor-status` can show an alert that is over,** for up to 5 minutes after a restart of Prometheus, because it reads the last known value.

## Phase 5: Avro, a schema registry, and a schema that changes

### D5.1 Slice 5.0a: what the review of Phase 8 asked for (2026-12-25)
- **Kafka and Spark's page answer on this laptop only.** Their ports are bound to 127.0.0.1. Before, anybody in the same network could write into the topic. Kafka's container was made new once for this; its volume stayed. The topic's
  ID, all offsets and the settings are the same before and after. From WSL's own network address both ports refuse.
- **A lease's owner that has ended but is not cleared away counts as gone.** Such a process (a "zombie") still has its number, so `make replay` thought its owner was alive and refused for ever. Its state is now read as well.
- **Three alert rules got a test at their edge.** The mentor broke 26 rules and 3 stayed green: both leases held at once; 2 late rows for 19 on time; `valkyrie:released` at 1,799, 1,800 and 1,801 s. With each rule broken on purpose, its test is red.
- **Gold's container has ended either way.** Newer Docker versions pass the stop signal on, so our own rule never gets its turn. The test accepts both ways, and a third case with SIGKILL holds only through our rule.
- **`make venv` updates a folder that has an environment** (`uv venv --allow-existing`, all three).
- **"Recovers" has a better question, for the next run only:** the oldest message waits at most 30 s again, within 180 s of the restart. Measured first, on last night's 318 moments without a kill: the new question misses none, the old
  one 3.1 %. The three kills of that night would have needed 94.8, 89.2 and 95.2 s. That night's result stays "missed".

### D5.2 Slice 5.0b: the job's memory, three hours side by side (2026-12-25)
- **The question:** the job had reached 2.891 of its 3 GiB (D8.5), and Avro needs room. The line: highest value under 2.7 GiB, batches at most 10 % slower.
- **How it was measured** (`bench/memory_hour.py`): two jobs at a time read the same messages for an hour, each into its own copy of the real lake, and differ in one setting. The expected number was written down before each hour.

  | Setting | Highest | Expected |
  |---|---|---|
  | heap 1536m (before) | 2.962 GiB | 2.85 |
  | heap 1280m | 2.735 GiB | 2.64 |
  | heap 1280m, `MALLOC_ARENA_MAX=2` | 2.206 GiB | 2.50 |
  | the same and `-XX:TrimNativeHeapInterval=10000` | 2.172 GiB | 2.40 |
  | heap 1280m, new Avro code and Avro messages | 2.829 GiB | 2.78 |
  | **heap 1280m, `MALLOC_ARENA_MAX=2`, Avro (now)** | **2.352 GiB** | 2.25 |

- **Decision: heap 1280m and `MALLOC_ARENA_MAX=2`.** The limit stays 3 GiB and the budget line 8.6.
- **Why the second setting does so much:** the C library gives threads memory from up to 64 pools (arenas) here, and what is freed stays in its pool. The job has about 500 threads. The memory that Java itself does not count went from about 600 MiB to 86.
- **The price:** silver's middle batch 1.5 % slower through the heap and 2.9 % through the arenas, so about 4.5 % together.
- **Not taken: the trim setting.** 0.03 GiB more is not worth one more setting to explain. A limit of 3.5 GiB was the fallback, and is not needed.
- **Only the two jobs of one hour may be compared.** In hour 2 the same job's middle batch took 21.4 s in one quarter and 16.0 s in another, and the job beside it did the same: that is the laptop.

### D5.3 Slice 5.1: the registry, and how an event lies in Kafka (2026-12-25)
- **Karapace 6.2.4** (Apache licence, 114 to 128 MiB here) in place of Confluent's registry. It speaks the same protocol, so a change back is one image. It runs only while something is sent or the job starts, and keeps its schemas in Kafka.
- **An Avro message is: a zero byte, the schema's number (4 bytes), the event.** JSON never starts with a zero byte, so both can lie in the same topic, and no old message has to be converted. The simulator sends Avro unless told otherwise.
- **git holds the schemas** (`common/schemas`), and only `python -m common.registry register` puts them into the registry. The simulator asks for a number and registers nothing: a producer that registers what it sends would make the rule worthless.
- **The rule is FULL_TRANSITIVE:** every version can read what every other one wrote, because old and new messages lie mixed for as long as Kafka keeps them. The price: only optional fields can come or go.
- **What the events are does not depend on the format.** The same seed gives the same events, checked byte by byte.
- **Healthy means that it can write.** The health check asks the registry's `/master_available` for `true`. Before, it asked for the list of schemas, and that answer comes seconds too early (WHAT_BROKE). `make registry-up` and the job on GitHub wait for nothing else.

### D5.4 Slice 5.2: the job reads both, and a number it does not know can be healed (2026-12-25)
- **The job asks the registry once, when it starts,** and keeps number, schema and fingerprint in a file beside its checkpoint. While it runs it needs no registry, and a dead one never stops it. Without an answer at its start it goes on with
  the file.
- **A job that knows no schema at all does not start without the registry** (2026-12-27, found by the mentor). There is an address, the file holds no schema, and nobody answers: the job asks again for 30 s, then it refuses (exit 2) and says what to do. It asks before it
  writes anything, even before it stores the topic's ID. Going on would make a dead letter of every Avro message: a replay heals them, but a first start should not need one. With one known schema in the file nothing changed: a registry that is off must not stop a job that worked
  yesterday. **Tried with the real job** the same day: without the registry it ended with exit 2 after 45 s and 7 tries, and no file was written; with it `make smoke-avro` went through ([output](evidence/phase10c/smoke-avro.txt)).
  On the mentor's machine a registry that came up while the job was asking was found, and a stop while it was asking ended with exit 0.
- **A topic with JSON only needs no registry.** `SIM_MESSAGE_FORMAT=json` in front of `make` gives the job no address, and then it asks nobody. A registry that answers "I know no schema for this topic" does not stop the job either: our simulator refuses to send Avro in that
  case, so only JSON can come.
- **A number whose schema is another one now is refused** (exit 2, nothing written). That happens when a registry loses its memory and gives the numbers anew. Reading on would give wrong values without any error.
- **An unknown number is a dead letter, `unknown_schema_id`,** with its bytes. After a restart that knows the number, `make replay` reads it again and puts the event where its watermark says. So the right order is: register, restart the job, then
  send. The wrong order costs a replay and loses nothing.
- **Bytes that are not what their number says are `bad_avro`.** Avro has no checksum: cut or strange bytes can still give an "event". So the job writes each event back into bytes and compares. A message that says "a text of 2 GB follows"
  must not take that memory: the library's limits stand at 1 MiB.
- **Bronze keeps the bytes and the number, and the event as JSON text in `raw_value`.** Everything after bronze goes on reading JSON. Four new columns: `assists`, `raw_bytes`, `schema_id` and `decode_error`. The plan had two; without the last one nobody could tell "unknown number" from "broken" later.
- **Verify reads the bytes with another library** (fastavro, not Spark's) and compares every event of the run: rule R16.

### D5.5 Slice 5.3: rules version 3, what the warehouse cannot hold (2026-12-25)
- **One new last rule, `not_storable`:** a NUL character in a text, a key over 200 characters, gold over 10^12. Before, such an event passed every check, and then the warehouse's loader refused the whole load (D6.2, F3).
  Now one event waits as a dead letter, and the rest is loaded.
- **The fourth value, a time outside the years 1 to 9999, is `bad_event_time`, and under every rules version.** The plan had it in the new rule. But the tests showed that such a message does not reach any rule: it ends the job (WHAT_BROKE). So it is refused where the
  message is read, the same for JSON and Avro.
- **It is the last rule,** so a message that was refused before keeps its old reason.
- **For new messages only.** The live job stays on version 1 until the owner changes it (`QUALITY_RULES_VERSION`). The loader keeps its own check: events accepted under the old rules are still there.
- **The limits stand in two files,** the job's and the loader's, because neither may import the other. A test compares them.

### D5.6 Slice 5.4: version 2, `assists` (2026-12-25)
- **`kill` gets `assists`: how many players helped.** Optional and empty by default, so version 1 stays readable and an old reader is not disturbed.
- **It goes to silver and no further.** The warehouse's loader names the column that it does not know and goes on.
- **Version 2 events need rules version 3.** Under versions 1 and 2 the old rule `unsupported_schema_version` refuses them, as it should.
- **A chaos round over the switch, for the live step** (`make chaos E2E_ARGS="--round 7"`): version 1 first, version 2 from the first start after its end, ten kills across both. It does not begin when the job's rules refuse version 2, and it fails when no kill came after the
  switch. Every Avro run in a chaos round must also pass R16. Tried with the stand-ins only; the first real run belongs to slice 5.6.

### D5.7 What the mentor's review of Phase 5 changed (2026-12-25)
The mentor sent 59,000 odd messages through the code. Three older faults stopped the job for good or lost an event (WHAT_BROKE). These are the decisions behind the fixes.

- **Delta's log is cut at `\n` only,** in both places that read it. Python's `splitlines()` also cuts at U+0085, U+2028 and U+2029, and Delta writes texts from the events into its log as they are. All other uses of `splitlines()` were looked at: they read Docker's
  output, `.env`, Spark's own offsets or error texts, and our log lines are plain ASCII. None of them reads a text from an event as data.
- **Rules version 3: a message is exactly one JSON object, or it is `not_json`.** Spark reads the first object and does not look further. The mentor's check puts the message into brackets and counts: `[{A}]` has one element. One case got past it: `{A}]{B}` closes our
  bracket early and still counts as one. So a second array must have one more element behind the message. No text can pass both and hide something.
- **Such a dead letter gives no event at all:** all its fields are empty and its key is the Kafka offset. With the id of A as its key, a later valid copy of A would mark the only trace of B as solved. The whole text stays in `raw_value`. Verify learns from the dead
  letter which messages these are, and rule R11 judges the decision itself.
- **Also in version 3: `\z` in place of `$`** for patch and player id. `$` lets one line ending pass at the very end, and gold would show two patches that look the same.
- **Versions 1 and 2 keep their verdicts.** What was accepted stays accepted, also in a rebuild.
- **The topic refuses a message whose timestamp is over 10 years back** (`message.timestamp.before.max.ms`). Kafka takes any number, and Spark's own Kafka source stops on one like -(2^62) before our code sees it. `make up` gives the limit to a new topic and to one that is
  there already. Too far ahead was never possible: Kafka's default is one hour.
- **Verify has a JSON reader of its own now, 120 lines.** Python's `json` differs from Spark's reader in both directions: it takes NaN, refuses 'single quotes', and ends with an error on 1,000 brackets or 5,000 digits. The new one was compared with Spark on 11,000 odd texts.
  Under version 3 both say the same, down to every reason. Under 1 and 2 one difference is known and written in the file: broken JSON inside a text field.
- **`make monitor-up` makes the containers of Prometheus and Alertmanager new each time,** `make grafana-up` the one of Grafana. They keep the folder they were made with, and a change of branches takes it away. The numbers lie in a volume and stay. The price: some seconds
  without a look at every start.
- **At exactly 1,800 s the number `valkyrie:released` says "in time",** as the alert and the judge do. Before, the panel said "too late" one second earlier than the alert.
- **One class of Spark may only log errors** (`AvroSerializer`). It wrote the same harmless warning over 4,000 times an hour, and the job's log was six times as long.
- **The jars of the Spark image come from one of three servers:** `repo1.maven.org`, `repo.maven.apache.org`, and Google's copy of Maven Central. The next one is asked only if the one before does not have everything. `jars.sha256` decides whether a jar is the right one, not the
  server. Before, a jar that Maven Central did not have was also looked for at `repos.spark-packages.org`; now it is not.
- **The check for "one message, one object" runs once per message.** As a part of every rule it doubled the time of the rules. Now version 3 needs 9.0 s for 400,000 messages, version 2 needs 7.0.
- **A permanent test,** `tests/spark/test_odd_messages.py`: 1,500 odd messages from a fixed seed, JSON and Avro, through bronze and silver in two starts, then verify and gold. Every message must end in exactly one place.

### D5.8 Slice 5.6: Avro on the live tables (2026-12-25)
- **The order was: backup, registry, job, sender.** The registry had versions 1 and 2 before the job started, so the job knew both numbers before the first Avro message came. The seven runs, the replay, gold and verify were rehearsed on a topic of their own; the chaos round, Kafka's stop and the warehouse were not. The expected numbers were written
  down before that.
- **Old rows did not change.** Bronze got four columns, the dead letters two, silver and late one (`assists`), all empty in old rows. The same 25,897 messages, 23,078 rows in silver, 1,745 late and 1,200 dead letters were there after the start, and all 4,559 data files.
  At the very end, after every test, all 5,560 data files of the backup were still in the lake, byte for byte.
- **The live job judges by rules version 3** since 21:15 UTC on 25 December. Older messages keep their verdict.
- **Seven runs, 1,701 messages,** as planned: versions 1 and 2, 44 of them damaged on purpose. All 1,628 events are in silver or late exactly once, 29 duplicates were dropped, and the 44 damaged messages are dead letters, each with the reason that the plan named.
- **While two runs were being sent, the registry got a SIGKILL and Kafka was away for 33 s.** The job read on, without a new start.
- **Chaos round 7:** ten SIGKILLs in one run, six under version 1 and four under version 2. 544 messages, 515 of 515 events, none twice, verify PASS for all three parts. Version 2 began before start 7; the plan had guessed stop 4 to 6. Two kills hit the start-up phase, where
  the round wishes for four; it only reports that.
- **A replay of the 24 messages with an unknown number heals nothing,** as planned: these numbers never existed. All 24 stay open, and no table changed.
- **Gold and the warehouse** know nothing of `assists`: the loader names the two columns and goes on. Gold run 33, load 13, build 21, compare equal, released.
- **Memory:** the job at most 2.08 GiB, the registry 0.12.
- **The smoke tests of the final gate, on the live topic:** 11 of 13 runs passed at the first try, one at the second, one gave no verdict. In all 2,903 messages went into the live topic.
  - `smoke-recreate` could not begin: it did not register the schemas for its own topic (WHAT_BROKE). Fixed, run once more, passed.
  - **`smoke-late` said "not checkable".** Its 253 events are all there, none twice. The test may judge the sorting of late events only when every event reached its batch within 60 s, and one needed 61.7 s. That is no accident: a silver batch now
    takes 19.4 s, so the test had 17 of them, against 26 and 20 in Phase 4 (longest waits 52.2 and 49.7 s). The next points say what was found out since.
- **Alerts:** `DeadLetters`, `ManyLateEvents`, `DataNotFresh` and `JobDown` fired where a test sends bad or late events or kills the job, and cleared. **`DiskLow` fired by itself, and it was right:** for one reading of 15 s C: had 9.5 GB free, then 12.2 again. Something in
  Windows took 2.7 GB for a moment; it is not known what. Nothing was damaged. The script of the live run did not look at the alerts between the tests; the next one should.
- **From here on the pair is: rules version 3 and event version 2.** Both stand in `.env.example`, so `make up` in a new clone sets them. Without a `.env` the old pair stays the default: a person who updates decides alone. Four smoke tests need the old pair and set it in the
  Makefile. The alternative was new test data for them; that would change tests that Phases 3 and 4 were accepted with.
- **There is no way back to the code before Phase 5.** It makes a dead letter of every Avro message (the mentor tried it). The live folder `~/valkyrie` stays on a commit that has Phase 5.
- **Final gate:** the whole Spark suite once (29 files, 326 tests), 167 warehouse tests, the registry, alert and DAG tests at `cb3c207`; `make smoke-avro` at `29f8166`; lint and 2,004 unit tests in two time zones at `c02850f`. Outputs: `docs/evidence/phase5/`.
- **A fresh clone found one red unit test, and it is repaired.** The new `.env` says event version 2, the Makefile hands that to the tests, and one example file was then built differently. Nothing that the pipeline runs was touched. Then a new clone of `c02850f` was green: 15 of 15 steps, 2,004 unit tests.
- **`make optimize` on the live tables (26 December).** It had refused since Phase 6, because the Makefile passed the live lake as if it were a copy; so did four other commands (WHAT_BROKE). With a checked backup first: silver 748 live files became 22, the control table 759 became 1, and all rows are equal, value by value.
  - **Its last check needs four hours now.** It opens every file again for each of 2,046 old versions. The command gives it one hour, so it ended with an error and left its two locks. The check went on in its container and found no difference. Then the owner had the locks released.
  - The same question with every file opened once takes 20 seconds. That check is the first step of the speed tests (10b). Until then, `make optimize` on the live lake cannot end green.
- **`smoke-late` once more, after that.** PASS: 246 of 246 events, none twice, verify PASS. The longest wait was 57.1 s, so it is still close to the limit of 60.
  - **The middle silver batch took 13.9 s instead of 19.0,** 21 batches instead of 17. Batches with late events went from 19.7 to 14.0 s, those without from 19.7 to 15.7 s (measured from one batch to the next).
  - **By the rule fixed before the run (14 s or less) the many small files were the reason.** The forecast, 16 to 19 s, was wrong. Three things keep this from being a proof: it is one run each; the PC was restarted between them; and the code before Phase 5 took only 13 s with the
    same number of files. The speed tests (10b) must measure it.
- **Not shown:** Avro over days; a registry with more than one copy; a sender that is not ours.

## Phase 9: the dashboard

### D9.1 A login of its own (2026-12-26)
- `dashboard`, made by `make dashboard` each time, like the exporter's: a member of `reader`, read-only, three connections. New: a statement ends after 10 s, it waits at most 2 s for a table, and a forgotten transaction is ended after 5 s. Its password is in a file of its own, outside the repo.
- **`make dashboard` never starts Postgres.** `make warehouse-up` makes the container new when a `WAREHOUSE_*` variable is set (WHAT_BROKE). A reader must not be able to do that.

### D9.2 The rule for reading beside a build (2026-12-26)
- dbt replaces tables while we read. **Read ops.status, the tables, ops.status again; the numbers count only if both name the same build, released.** Otherwise once more after a second, then the last good numbers, with their release time and the reason.
- *Rejected: psycopg's normal way.* The first SELECT opens a transaction, and dbt waits for the table until the pipeline fails.
- *Rejected: one REPEATABLE READ transaction per page.* A table that dbt replaced afterwards shows 0 rows, without an error, and ops.status in it still says "released". Both are tests, so nobody has to believe this.
- **All tables of a release are read at once and kept in memory** until the release changes. So all pages show the same release, and a click costs one small question (0.02 s). *Tradeoff:* memory, see the README.
- **The mentor raced it on another machine:** four visitors, three builds, 1,067 answers, one set of numbers per release.

### D9.3 Pages (2026-12-26)
- A missing number is "not known", never 0. Each win rate has its 95 % interval (Wilson), because "1 win in 1 game" is not 100 %.
- The limit of the flags comes from dbt's settings, and is shown only if the version of the rule is the one in the table.
- The start file is `dashboard/start/app.py`, not next to `pages/`: Streamlit finds a folder with that name by itself and shows another menu.
- On the left of every page: one sentence about the project and the link to the code. "All matches here are simulated" stands there only with a snapshot, because only there it is checked.

### D9.4 The snapshot (2026-12-26)
- One release as Parquet, with rows and sha256 in a manifest. Written beside the old one and then swapped, so there is never half of one.
- **Only the simulator's matches, by three signs:** match ids are UUIDs, players are `p_` and six digits, champions are in the simulator's list. The players alone are not enough: a translated real match has `p_000001` to `p_000010`. Checked when writing and again when reading; a refusal names counts, never a value.
- **The live warehouse is refused: 9 of 6,457 player rows have the player "0".** *Rejected: allow exactly "0".* The owner decided that the rule stays strict; the public snapshot will come from clean data made for it (Phase 10b).
- A snapshot of generated matches is marked as an example, and its pages do not claim that they equal Spark's gold.

### D9.5 Streamlit in its own environment (2026-12-26)
- 41 pinned packages apart from `.venv`, as for dbt and Airflow. `make dashboard` opens on 127.0.0.1 only (Streamlit's default is every network), sends no usage statistics, and an unexpected error goes to the terminal, not to the page.
- CI runs the dashboard's tests in a job of their own, with a Postgres.

### D9.6 A start file for a public page (2026-12-26)
- **`dashboard/public/app.py` shows the snapshot, always.** It asks no environment variable: a page that anybody can open must not be turned into one that reads a database.
- **It has a `requirements.txt` of its own, 34 packages without a database driver.** So it could not reach Postgres even if it wanted to. For that, `psycopg` is imported in two modules only, `postgres.py` and `login.py`. A test compares the versions with `requirements/dashboard.txt`.
- **Its settings lie beside it** and win over the project's: address 0.0.0.0, which a hosting service needs, and no question to the internet for our own address.
- **The test starts it like a hosting service** (a bare copy of the repo, `streamlit run`, no driver, an environment that names Postgres) and visits it over Streamlit's own connection. Streamlit's test tool cannot show this fault: it puts the project's folder on the path by itself.
- Not shown: a real hosting service. Nothing is online. (Since 27 December 2026 it is, see D9.7.)

### D9.7 The public page says what it is, not which release it is (2026-12-27)
- **The page is online:** https://valkyrie.streamlit.app, on Streamlit's free host, from the branch main. It is the start file of D9.6, so it shows the saved snapshot and can reach no database.
- **A visitor saw five technical numbers first:** released, age, build, load, gold run. They help whoever runs the warehouse. For a saved snapshot they say nothing, and the age grows to weeks.
- **So a saved snapshot begins with one sentence:** how many simulated matches these are, counted in the table, what they went through, and that the same pipeline was killed on purpose in other runs. Then the line about Spark's gold, then the snapshot's date in small letters.
- **The live warehouse keeps its five numbers.** Example data for the tests keeps them too: Spark never saw it, so the sentence would be wrong there.
- **The page Matches says why a match has a finding:** the simulator damaged 490 of the 98,956 events on purpose, they lie in 469 of the 3,667 matches, and these are exactly the 469 with a finding. A test makes the run again from its seed and compares every match, so a new snapshot for which this is not true fails it.

## Phase 10b: how fast is it, and what limits it?

### D10.5 The check of old versions: every file once (2026-12-26)
- **After `optimize` and `vacuum` a check asks whether every old version still holds its rows.** Until now Spark opened every file again for each version. The live lake has over 2,000 versions, so it needed four hours, and the command gives it one (D5.8).
- A data file never changes, so four smaller questions give the same answer (`streaming/version_check.py`):
  1. Spark opens every file once and counts its rows.
  2. Our own log reader adds them up for every version and compares them with the log, file by file.
  3. Delta opens one version per checkpoint, the last one before the next checkpoint. So it reads every checkpoint and nine of ten commits, and a fault in our own reader cannot hide.
  4. Spark reads all checkpoints in one job, and they must name the same files and rows.
- **Point 4 was not in the mentor's design; a test asked for it.** If a checkpoint lost a file that a later commit replaces, the versions in between are wrong and the last one is right again. The old check finds that, points 1 to 3 do not.
- If point 3 or 4 finds a difference, Delta opens every version of that stretch. So the answer names exactly the wrong versions.
- **The judge is the old check:** seven kinds of damage in copies of one table (a lost file, a lost row, a damaged file, a wrong number in the log, a checkpoint that lost a file, the same in one that heals, a damaged checkpoint). Both checks name the same versions each time.
- **The new check sees one thing more:** two files with a wrong number of rows that add up to the right sum.
- **Delta gets `DELTA_SNAPSHOT_PARTITIONS` here too** (4 instead of 50), as in the job, gold and the replay.
- **After its hour a run that only reads is ended, container included, and both locks are given back.** Before, the container went on alone and the locks stayed. After a run that writes they still stay: nobody knows how far it came.
- *Tradeoff:* one look of Delta takes 1.7 s on the laptop, so the check still grows with the lake: 8 minutes for the copy of the live lake (2,086 versions of silver and control, 2,115 files). 7.6 of them are Delta's 209 looks; reading every file took 14 seconds. With other work beside it.

### D10.6 How fast it is (2026-12-26)
On the laptop (8 threads, 11 GB for WSL), one Kafka broker, Spark with 4 worker threads and a heap of 1,280 MB, generated Avro messages of event version 2 with 1 % copies and 0.5 % damaged ones.

**Catching up** (1,001,323 messages wait in Kafka; the next batch starts at once):

| Messages a batch | Messages a second, through silver | Bronze, while silver runs too | Events in the late table |
|---|---|---|---|
| 5,000 | 1,485 | 1,567 | 68,302 |
| 20,000 | 2,473, 2,423, 2,098 | 3,199, 2,967, 2,547 | 21,990, 19,822, 21,648 |
| 50,000 | 2,346 | 4,104 | 8,899 |

- **The processor is full first.** The machine is at 75 to 79 % in the middle, the disk is busy 4 % of the time, Kafka uses a tenth of one core, the job stays under 2.4 of its 3 GiB.
- **Every run ends with the same 986,492 events, each once.** Counted with Spark SQL that imports nothing from the job; verify agrees for one of the runs.
- **The batch size decides how many events are late,** because the generator sends match by match, so the times jump back between batches. Late events go to their own table, and gold reads both.
- **5 million did not get through at first.** After 11 minutes a join of silver's seventh batch no longer fitted into memory (WHAT_BROKE). With the limit of D10.8 they do, with a SIGKILL in the middle of a silver batch: 5,005,261 messages in 2,441 s, the kill and the new start included, so 2,050 a second. No silver batch had more than 133,350 messages, and the job used at most 2.5 of its 3 GiB. Spark SQL then found 4,930,654 events, each once, 24,691 dead letters and nothing missing.

**A steady rate** (10 minutes each, the job's usual settings, from Kafka's clock to the commit):

| Events a second | Middle | 95 % | Worst | One silver batch | Keeps up |
|---|---|---|---|---|---|
| 100 | 32.8 s | 43.7 s | 51.3 s | 18.3 s, 2,000 rows | yes |
| 100, final code | 32.9 s | 43.3 s | 49.6 s | 19.2 s, 2,000 rows | yes |
| 500 | 54.1 s | 76.6 s | 87.4 s | 31.7 s, 15,000 rows | yes |
| 1,000 | 64.6 s | 93.1 s | 104.6 s | 37.9 s, 40,000 rows | yes |

- The final code has D10.7 and D10.8; the other three rows are from before them. At 100 a second the two make no difference that can be seen (D10.7).
- An event waits for bronze's next batch, then for the silver batch before its own, then for its own. So the length of a silver batch counts about one and a half times.

**Where a silver batch's time goes** (about 40 rows a batch, two versions of the job always side by side on two copies of the same lake, middle of about 15 batches each):

| Files in silver, started first | Without bad rows: before Phase 5 / after it | With bad rows: before / after |
|---|---|---|
| 22, old code first | 17.6 s / 17.6 s | 26.8 s / 27.3 s |
| 22, new code first | 17.3 s / 18.8 s | 25.7 s / 28.5 s |
| 750, old code first | 18.1 s / 20.5 s | 31.5 s / 31.5 s |

- **Every step has a clock, and the steps add up to the batch within 0.02 %.** Without bad rows: planning 7 s, writing silver 5.5 s, the control row 2.4 s, the resolutions 1.9 s. With bad rows the dead letters' step comes on top, 11 to 13.5 s.
- **A batch is slow because of how often Spark is asked, not because of its rows.** There are about ten such questions in a batch, each takes 0.5 to 4 s, and 40 rows are nothing for any of them.
- **Phase 5 costs 0 to 13 %,** 6 % on average over all batches.
- **Reading old state again cost much:** the watermark 1.6 to 1.9 s with 22 files and 3.1 s with 750, the open dead letters 1.0 to 1.7 s. Only this job writes both. That is where D10.7 begins.

**Gold and the warehouse:**

| Messages | Gold | Load | dbt | Compare |
|---|---|---|---|---|
| 99,888 | 58 s | 3.7 s | 15 s | 0 differences |
| 1,001,323 | 89 s | 39 s | 85 s | 0 differences |
| 5,005,261 | 221 s | 454 s | 406 s (Postgres with 1 GB) | 0 differences over 183,550 matches |

- **Verify needs more than its 1 GB heap for 1 million messages.** It loads every raw message of a run at once and gave up after 8 minutes. With 2.5 GB, set from outside, it says PASS after 16 minutes. For larger runs only the count is left.
- **At 5 million Postgres got 1 GB instead of 512 MB** (`WAREHOUSE_MEM_LIMIT=1g`). The first build, with 512 MB, ended after 73 s, because our own health check restarted Postgres (WHAT_BROKE). With an init process and 1 GB it went through: no kill, no restart, and all of the 1 GB in use, the cache for files included. The init process with 512 MB was not tried. 512 MB stay the default: they were enough for 1 million.
- **The build at 5 million writes 2.3 GB of temporary files,** and Docker's disk file on Windows does not shrink afterwards.
- Each number is one run, except where three stand. Nothing else computed beside them.

### D10.7 Silver remembers its last batch (2026-12-26)
- **Every silver batch read two things again that only this job writes:** the control table, for the watermark, and the open dead letters. Now it keeps both from the batch before.
- **Nothing is taken on trust.** Each value counts only while its tables have the versions that this job saw last. After any other write, for example a replay's, it is read again. A new job, a batch that runs again and the first batch after the snapshot read as before.
- **What a batch writes, and in which order, is unchanged.** The test runs nine batches with and without the memory: every table and every control row are equal, clocks and first attempts aside (`tests/spark/test_silver_memory.py`).
- *Rejected: trust the lease alone.* Only one job writes while it holds the lease, but a table can also be changed by hand, and looking at the newest version costs one look into a folder.
- *Tradeoff:* the ids of the open dead letters stay in Spark's memory between batches.
- **The second change: the dead letters' step asks Spark once for all its counts,** not three times (by reason, already accepted, already there). Then the MERGE takes its rows from the same memory. The rows and the order of the writes are unchanged; the tests with crashes after each step say so.
- The test counts reads: over nine batches the watermark is read once instead of eight times, the open dead letters four times instead of eight.
- **What the two changes save (2026-12-27):** the job before them and after them side by side, on two copies of the same lake with 22 files, about 40 to 80 rows a batch, 28 to 32 batches each; then the new one alone. The middle of the batches:

| Run | Without bad rows: before / after | With bad rows: before / after |
|---|---|---|
| side by side, old code first | 21.2 s / 19.1 s | 35.5 s / 32.7 s |
| side by side, new code first | 20.0 s / 16.2 s | 36.1 s / 31.4 s |
| new code alone | 15.8 s | 23.0 s |

- **So 10 and 19 % without bad rows, 8 and 13 % with them.** On the mentor's machine it was 10 % (12.4 s to 11.1 s, alone). The goal, a small batch under 10 s, is missed.
- **A part of the gain is lost again.** Without bad rows, both runs together: planning 7.5 s to 5.8 s, because the watermark is not read any more, and the resolutions 2.3 s to 0.8 s. But writing the control row went from 2.2 s to 3.6 s, most likely because the watermark's read had warmed up the same table, and now the write is the first to open it.
- **At a steady 100 events a second nothing is gained:** a batch took 18.3 s before and 19.2 s after, an event 32.8 s and 32.9 s. The watermark's read (1.0 s) is gone there too, but the batches differ by more than that: in the first run they took 17.1 s in the first half and 21.3 s in the second. Every batch there has damaged events, so the open dead letters are read again each time, 0.8 s as before.

### D10.8 A silver batch has a limit in bytes (2026-12-26)
- **Why:** while the job catches up, silver's batches grew to 280,000 messages, and a join no longer fitted into memory. The job ended, and every new start failed at the same batch, because it was already planned in the checkpoint (WHAT_BROKE).
- **`SILVER_MAX_BYTES_PER_TRIGGER`, 32 MiB,** beside the limit of 1,000 files. In quiet times the files are tiny and neither limit matters; while catching up a file has 0.84 MB and 3,333 messages, so a batch gets about 133,000. *Rejected: fewer files.* The same number would be far too small in quiet times or too large while catching up.
- **It is a soft limit:** Delta stops at the first file that reaches it, so a batch can be larger by one file.
- **Spark builds a join table in memory only for sides under 1 MB** (its own default is 10). It measures the compressed rows, and the table in memory is many times larger. Small batches keep the fast way. In the mentor's test this alone was not enough: a batch of 520,000 messages died later, with "Java heap space".
- **A batch may now end inside a bronze version.** The limit of 1,000 files allowed that before, but it was rare. What it means:
  - *Late events:* each batch is judged by the batches before it, so rows of one bronze version can be judged by its other rows. Smaller batches make more events late. They go to the late table, and none is lost.
  - *A kill:* the checkpoint holds the place inside the version, so the batch runs again with the same rows and the same split (tested).
  - *Replay:* it takes each dead letter's own watermark, never a bronze version.
  - *verify, `make optimize` and the catch-up check* do not take a version as read until its last file is read. When the job has caught up, that is always so.
- **Small batches are not slower with it.** The new code of D10.7's side-by-side runs has this limit too, and it was the faster one in both orders.
- **The way out for a job with such a batch in its checkpoint:** start it once with this fix, or once with a larger heap. Both were done with the lake that crashed:

| Start | Result |
|---|---|
| Old code, heap 1,280 MB | the same crash, after 3 minutes |
| New code, heap 1,280 MB | the batch of 279,967 goes through in 88 s, the next ones have 133,000 |
| Old code, heap 2,560 MB in a container of 5 GB | goes through in 90 s, and a batch of 559,955 after it in 143 s |

- The command for the larger heap: `make spark-up SPARK_DRIVER_MEMORY=2560m SPARK_MEM_LIMIT=5g`, and without the two settings the next time.

### D10.9 One README for one minute, and a page for each phase (2026-12-27)
- **The README has one screen for somebody who has one minute:** a sentence, a small diagram, a picture, five numbers with their evidence, five commands, what was proven under failure and what is not proven.
- **The long texts of the phases moved to `docs/phases/`, one file each.** Unchanged except for links: a script moved them, put them together again and compared. The table of the folders and the paragraph about the checks on GitHub stand in the index there.
- **A test follows every link and every path** in the README and in `docs/phases/` (`tests/unit/test_readme_links.py`). It needs no network, so a link to another site is only looked at for its form.
- **35 SIGKILLs, not 30.** Counted again from the evidence: rounds 1, 2 and 7 with ten each and round 6 with five, all passed. Round 3 also had kills, but it failed (WHAT_BROKE), so it does not count. Kafka was stopped eight times, in rounds 5 and 6.
- **dbt's own page about the warehouse goes on GitHub Pages** on every push to main (`.github/workflows/pages.yml`). It is built from the test lake with invented data. The job that builds it can only read. The job that puts it there has two rights, `pages: write` and `id-token: write`, and runs no code of this repo. No secret is used. *Rejected: committing the page.* It would show an old state as soon as a model changes (D6.3).
- **License: MIT.**

### D10.10 It runs for every user, and on a machine that has never seen it (2026-12-27)
**Any user id**
- **Our three images run with the id of whoever runs `make`.** The containers write into that person's `./data`, `./manifests` and alert folder. Until now the id 1000 was built in, so for everybody else the job ended at its first write (WHAT_BROKE).
- `make` passes its own id to the build (`APP_UID`), the image makes a user with it. 0 is root, who is there already. The mentor tried it with 1000, 1001, 0 and 1250001234.
- **`--no-log-init`,** because `useradd` otherwise writes a login record at the place "id times record size", and a very large id blows up the image.
- *Rejected: `user:` in docker-compose.yml, without a new build.* Tried: the id then has no home folder in the image, and Spark does not start ("basedir must be absolute: ?/.ivy2.5.2/local").
- *Tradeoff:* the image belongs to one user, the last one who ran `make`. Two people with different ids on one machine cannot use it at the same time.
- **Without `make`:** Airflow, the smokes and the chaos rounds start containers themselves, but they take the images that `make` has built, so the id is right. Only if an image is missing would Compose build it, with 1000. `spark-gold`, which Airflow uses, has no build at all. Only the monitoring's start (`monitoring/service.py`) builds, and it now sets the id itself. A `docker compose ... --build` typed by hand gets 1000. A changed id alone makes no container new: Compose does not count build settings.

**A first start on a clean machine**
- **The workflow `first-start` runs the README's five commands on a GitHub machine,** at every push to main and to `v*`, and by hand. No cache: images, packages and Python itself are downloaded.
- **`.github/first_start.py` takes the commands out of the README,** so the text and the test cannot drift apart. It stops at the first command that fails. `make dashboard` never ends by itself, so it has to answer within two minutes and then gets a Ctrl+C.
- Each run's summary has the time and exit code of every command, the disk used and the user id. That id is not 1000 there, so the first half of this decision is tested too. After a failure the containers' state and their last 80 log lines are printed.
- **It is a watchman, not a gate.** It downloads several GB from other people's servers, and a slow one must not stop a merge. So it is never a required check, and nothing in it is tried twice.
- The script gives up after 40 minutes, GitHub after 45. Otherwise a command that hangs would leave no summary and no logs.
- *Rejected: the same on the laptop, in a fresh clone.* Phase 10c did that, and it was green while the fault above was there (WHAT_BROKE).
