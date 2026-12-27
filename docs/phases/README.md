# The phases, one page each

VALKYRIE was built in phases, and each page says what its phase does, how to run it, what is tested and
what its limits are. The texts were written when the phase was finished, so the numbers in
them are from then. They stood in the main README until Phase 10c, so where a page says
"this README", it means these pages. Commands are run from the repo's top folder.

| Page | What the phase brought |
|---|---|
| [Phase 1](phase-1.md) | a simulator, Kafka and a Spark job that keeps every message |
| [Phase 2](phase-2.md) | Delta tables, each event once, a watermark for late events |
| [Phase 3](phase-3.md) | quality rules, dead letters, replay, gold |
| [Phase 4](phase-4.md) | kills at random moments, and judges that count afterwards |
| [Phase 5](phase-5.md) | Avro, a schema registry, a schema that changes |
| [Phase 6](phase-6.md) | the warehouse in PostgreSQL, built with dbt |
| [Phase 6b](phase-6b.md) | a flag for players who may cheat |
| [Phase 7](phase-7.md) | Airflow runs the batch steps |
| [Phase 8](phase-8.md) | monitoring, promises (SLOs) and alerts |
| [Phase 9](phase-9.md) | the dashboard |
| [Phase 10b](phase-10b.md) | how fast it is |

Phase 5 was built after Phase 8. Phase 10a made the checks run on GitHub (D10.1 to D10.4 in
[DECISIONS.md](../DECISIONS.md)).

## The checks on GitHub

On every push, GitHub Actions runs `make lint` and `make test-unit` on a clean Ubuntu machine, once
in UTC and once in Asia/Kolkata time (D10.1). A third job starts Postgres and runs the warehouse's tests
(D6.4), and a fourth the dashboard's (D9.5). The whole Spark suite runs there too, on 11 machines, when
its code, its tests or its image change (D10.2). Runs against a live Kafka and Spark job (the smokes and
the chaos rounds) stay on the laptop.

On every push to main a second workflow builds dbt's page about the warehouse from the test lake and
puts it on GitHub Pages (D10.9).

On every push to main, and to a branch whose name begins with "v", a third one runs the README's five
commands on a machine that has never seen the project (D10.10). It is a watchman: red means "look at
it", not "do not merge".

## Repository layout

| Path | Contents |
|---|---|
| `simulator/` | Event generator, send planning (pacing, lateness), Kafka producer, manifest writer |
| `streaming/` | Spark jobs (bronze, silver, replay, gold, maintenance), quality gates, watermark and oracle rules, leases, start-up guards, verify, test-only fault hooks |
| `common/` | Manifest reader, Delta log reader, logging, the event schemas and the registry's client, shared by the laptop and the containers |
| `warehouse/` | The loader (lake to Postgres), the dbt project, and the steps load, build, compare, release |
| `airflow/` | The DAG `gold_warehouse`, how it runs a command, and the start and stop of Airflow as user services |
| `monitoring/` | The exporter, the sampler on the laptop, the alert rules with their tests, the four dashboards and the program that makes them |
| `dashboard/` | The dashboard: three pages, the rule for reading beside a build, the snapshot, and the start file for a public page |
| `e2e/` | Orchestrators for `demo`, `smoke`, `smoke-dupes`, `smoke-restart`, `smoke-late`, `smoke-faults`, `smoke-bad`, `smoke-replay`, `smoke-gold`, `smoke-mixed`, `smoke-validcopy`, `smoke-stop`, `smoke-recreate`, `smoke-alerts`, `smoke-avro`, `soak` and the chaos rounds; the replay, gold and maintenance wrappers; the timing check |
| `bench/` | Timing probes used for D2.4; the memory and batch-time measurer for the smoke runs (Phase 3; with `NMT=1` also the JVM's native memory, `e2e/nmt.py`, D4.6) |
| `tests/` | Unit tests, the chaos harness's own tests (`tests/chaos/`), Spark tests, warehouse tests, manifest fixtures |
| `research/` | Outside the pipeline: real match data vs the simulator (counts only), and real matches through the pipeline as a backfill (`real_matches/`) |
| `docker/`, `docker-compose.yml` | Images and services (Compose profiles keep memory use low) |
| `docker-compose.faults.yml` | Test only: turns the fault hooks on; used only by `make smoke-faults` |
| `requirements/` | Pinned Python dependencies: laptop (`dev.txt`), simulator image, Spark image, dbt's own environment (`dbt.txt`), Airflow's (`airflow.txt`), the dashboard's (`dashboard.txt`) |
| `docs/` | `DECISIONS.md`, `WHAT_BROKE.md`, `phases/` (one page for each phase), `evidence/` |
