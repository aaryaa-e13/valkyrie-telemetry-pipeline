[README](../../README.md) · [All phases](README.md)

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
