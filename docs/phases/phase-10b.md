[README](../../README.md) · [All phases](README.md)

## Phase 10b: how fast is it?

Measured on the laptop with generated Avro messages; nothing else computed beside. Tables, conditions and what limits each number: [D10.6](../DECISIONS.md); the outputs: [docs/evidence/phase10b/](../evidence/phase10b/).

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
| What did two changes to silver save ([D10.7](../DECISIONS.md))? | 10 and 19 % of a small batch in two runs, 8 and 13 % when it has bad rows; at 100 events a second nothing that can be seen |

### Known limits (Phase 10b)
- **Postgres' usual 512 MB were enough for 1 million messages. For 5 million, give it 1 GB:** at the first try, with 512 MB, its own health check restarted it while dbt built ([WHAT_BROKE](../WHAT_BROKE.md)). The same command without the setting puts it back, and the data stays:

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
