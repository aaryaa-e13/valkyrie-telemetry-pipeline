[README](../../README.md) · [All phases](README.md)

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
