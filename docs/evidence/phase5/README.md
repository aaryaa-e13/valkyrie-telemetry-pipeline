# Phase 5: evidence

Outputs of the runs, as they were written. Changed only: names of folders, user and host, and lists over 60 entries are shortened.
`SHA256SUMS` has a checksum of every file: `sha256sum -c SHA256SUMS`.

| File | What it shows |
|---|---|
| `gate/spark29-summary.log` | The whole Spark suite, 29 files, 326 tests, once |
| `gate/warehouse.txt`, `registry.txt`, `alerts.txt`, `airflow.txt` | The other gates, once each |
| `gate/smoke-avro.txt` | `make smoke-avro`: both formats, a new version, a registry that dies, Kafka away, a replay that heals |
| `gate/a8-build-first-server-empty.log`, `jars-before.txt`, `jars-after.txt` | The Spark image built with a first server that has nothing, and the jars before and after: the same 301 files |
| `gate/steps.txt`, `gate/lint.txt`, `gate/test-unit-*.txt` | Lint and the unit tests in two time zones on the last commit with code |
| `gate/fresh-clone.txt` | A new clone of the last commit with code and only commands that the README names: 15 of 15 steps green |
| `gate/fresh-clone-first.txt` | The same at `f610116`: **one of 1,979 unit tests was red there,** because it read the event version from the clone's `.env`. That is why there are two |
| `late2/expected.md` | `make optimize` and the second `smoke-late` of 26 December: what I expected, written before, with every correction |
| `late2/steps.txt` | Both runs with their numbers: rows, files, batches, waits, alerts |
| `late2/optimize-refused.txt`, `optimize.txt` | The first try, which refused, and the second one: it did its work and then ran into its own limit of one hour |
| `late2/check-versions-container.txt`, `unlock.txt` | The answer of that check after four hours, and the two locks released after it |
| `late2/late.txt`, `parts.txt` | The second `smoke-late`: PASS. And the parts of a silver batch in both runs, with and without late events |
| `live/expected.md` | What I expected of the live run, written before it, with every correction and the time it was made |
| `live/steps.txt` | The live run, step by step, with the numbers counted without Spark |
| `live/verify-*.json` | `make verify` for the four runs, and for an old JSON run |
| `live/smokes/steps.txt`, `live/smokes/*.txt` | Chaos round 7 and every smoke test of the final gate, on the live topic. **`smoke-late` gave no verdict here;** it passed the next day, see `late2/`. `recreate.txt` is the second run, after the repair; the first one's error is in `steps.txt` |
| `live/alerts.txt` | Every alert of the night, among them 15 seconds of `DiskLow` that nobody had planned |
| `live/before-batch-job.log` | The job's own log from its first start on the live tables to its first stop |
| `alerts/point-*.txt`, `alerts/point-*.json` | The two alerts of Phase 8 that had no real fault yet |

**Which commit:** the Spark suite and the other gates ran at `cb3c207`. Everything live and `make smoke-avro` ran at `29f8166`, which changes only from where the image build fetches its jars. Lint, the unit tests and the fresh clone ran at `c02850f`. Since `29f8166` came repairs of test tools and of the Makefile, the new default settings and documents, and nothing that the job runs. `make optimize` and the second `smoke-late` ran at `29f8166`; `LAKE=` stands in the first command because the repair of the Makefile is newer.
