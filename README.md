# VALKYRIE

[![ci](https://github.com/aaryaa-e13/valkyrie-telemetry-pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/aaryaa-e13/valkyrie-telemetry-pipeline/actions/workflows/ci.yml)
[![spark-tests](https://github.com/aaryaa-e13/valkyrie-telemetry-pipeline/actions/workflows/spark.yml/badge.svg?branch=main)](https://github.com/aaryaa-e13/valkyrie-telemetry-pipeline/actions/workflows/spark.yml)

**A telemetry pipeline for an invented online game that loses no event and counts none twice, even while its parts are being killed. It runs on one laptop.**

**[Open the dashboard](https://valkyrie.streamlit.app)** (a free host: when nobody was there for a while, it may need a minute to wake up)

```mermaid
flowchart LR
    G[Simulator] -->|Avro| K[(Kafka)]
    K --> B[Bronze<br/>every message]
    subgraph spark ["Spark, Delta Lake"]
        B --> S[Silver<br/>each event once]
        B --> D[Dead letters<br/>+ replay]
        S --> O[Gold]
    end
    O --> P[(PostgreSQL<br/>built with dbt)]
    P --> W[Dashboard]
    A[Airflow] -. starts .-> O & P
    M["Prometheus, Grafana"] -. watch .-> K & B & P
```

![Win rates by champion and patch, each with its 95 % interval](docs/evidence/phase10c/public-champions.png)

*The game is invented and a coin decides who wins, so the win rates say nothing about a champion. They show that the intervals are right.*

## Five numbers

| | | Evidence |
|---|---|---|
| **5,005,261** | messages went through Kafka, Spark and Delta in one run, with a SIGKILL in the middle. Spark SQL then found every event exactly once, and the warehouse built from them equals gold | [counts](docs/evidence/phase10b/counts.txt), [warehouse](docs/evidence/phase10b/gold-and-warehouse.txt) |
| **2,100 to 2,500 a second** | is how fast it catches up on this laptop, in three runs over 1 million messages; the processor is the limit | [the three runs](docs/evidence/phase10b/speed/) |
| **35 SIGKILLs** | of the job at random moments, in four rounds that all passed, and 8 stops of Kafka: after each round every event was there once | [every stop](docs/evidence/phase4/chaos/stops.md), [the round with Avro](docs/evidence/phase5/live/smokes/chaos.txt) |
| **93 s** | until the alert after the job was killed, 20 s until it cleared | [phase 8](docs/evidence/phase8/) |
| **119 of 120** | planted cheaters were found, and 3 of 1,880 honest players wrongly flagged, at about 20 matches a player | [phase 6b](docs/evidence/phase6b/) |

## Run it

Needed: Linux or WSL2, Docker with about 10 GB of memory, GNU make and [uv](https://docs.astral.sh/uv/).

```bash
make venv venv-dbt venv-dashboard   # once: the Python environments
make up registry-up                 # Kafka, the topic, the schema registry
make demo                           # about 1,250 events through Kafka and Spark, checked against what was sent
make gold warehouse                 # the tables for the analysis, compared with Spark's own numbers
make dashboard                      # http://127.0.0.1:8501
```

In a fresh clone the five took 7 minutes ([the clock](docs/evidence/phase10c/fresh-clone.txt)), 5 of them `make demo`, whose last step
is silent for more than 3 minutes. The images and packages were there already. The first time their download comes on top, and
they need about 7 GB of disk.
After every push to main GitHub runs these five commands on a machine that has never seen the project, and [each run's summary](https://github.com/aaryaa-e13/valkyrie-telemetry-pipeline/actions/workflows/first-start.yml) has the times.
`make down` stops everything and keeps the data.

Only looking? `make venv-dashboard && make dashboard DASHBOARD_SOURCE=snapshot` shows 3,667 simulated matches without Docker.

## What was proven under failure

- **Kills lose nothing and store nothing twice:** the job, Kafka, the registry, gold, the loader, dbt and Airflow were each killed at chosen or random moments. After a kill a batch runs again, and the tables ignore what they already hold. That is *effectively once*, not "exactly once".
- **The message format changed while the pipeline ran:** from JSON to Avro, then to a second schema version, with ten kills while it changed.
- **Bad data goes to dead letters and can come back:** a replay heals it after the rules or the schema are corrected.
- **Real matches went through too:** 60 of them, 50 sent twice, ten too late, and the job killed once. Every event was there once, and no real id or name was found in the lake, the logs or the database ([evidence](docs/evidence/real-matches/README.md)).
- **The judges are tested too:** a lost event, a duplicate and a wrong table were planted, and the checks found them.
- **What broke is written down:** [what broke and how it was fixed](docs/WHAT_BROKE.md). The best one: while the job caught up after a pause, its batches grew until one no longer fitted into memory, and it failed again at every new start.

## What is not proven

- **One laptop, one Kafka broker, one Spark process.** A power cut of the whole machine was not tested, nor was more than one machine.
- **Two of five promises (SLOs) were missed** in the two-hour run: recovery after a kill, and memory. Memory was repaired later; the two hours were not run again.
- **Not in real time:** at 100 events a second an event needs 33 s in the middle until it is in silver, and 43 s at 95 %.
- **The numbers above come from generated data.** 60 real matches went through once, as a test. The cheat rule knows one kind of cheating.
- **`make verify` holds a whole run in memory:** for 1 million messages it needs 2.5 GB of heap.

## More

| | |
|---|---|
| Why it is built this way | [docs/DECISIONS.md](docs/DECISIONS.md) |
| Each phase in detail, with its commands, tests and limits | [docs/phases/](docs/phases/README.md) |
| The outputs behind the numbers | [docs/evidence/](docs/evidence/) |
| Which folder holds what | [the layout](docs/phases/README.md#repository-layout) |
| The warehouse's models, columns, tests and lineage | [dbt's page](https://aaryaa-e13.github.io/valkyrie-telemetry-pipeline/) |
| Every command | `make help` |

## Real-data check (research, not part of the pipeline)

Before the Phase 3 quality gates, the simulator's events were compared with 50 real ranked
matches from a public game API (match summary + timeline per match): missing fields, nulls,
odd values, timestamp encoding, event types with no simulator equivalent, and the reverse.
The game, champions and simulator of VALKYRIE stay fictional. Code, method and the findings
(counts and field paths only, no ids or names) are in
[research/real_match_data/](research/real_match_data/), see its
[FINDINGS.md](research/real_match_data/FINDINGS.md). Raw data is never committed. The sample
is small and not representative: recent games of top-ladder players on one server.

Later 60 real matches went through the whole pipeline as a backfill, on a topic, a lake and a database of
their own ([how and what](research/real_matches/README.md)).

VALKYRIE isn't endorsed by Riot Games and doesn't reflect the views or opinions of Riot Games or anyone officially involved in producing or managing Riot Games properties. Riot Games, and all associated properties are trademarks or registered trademarks of Riot Games, Inc.

## How this was built

VALKYRIE was built with AI assistance. This is exactly how:

- **Code:** written mostly by Claude Code, an AI coding agent,
  from written plans I approved. Most commits carry a
  `Co-Authored-By: Claude` line.
- **Planning and review:** done with Claude as a mentor. It
  proposed designs, tests and pass/fail rules, and reviewed
  every report with me.
- **My part:** I directed the project and made every decision,
  choosing among the options the agent and the mentor laid out.
  I approved each plan before any code was written and each
  pass/fail rule before any measurement ran, and I ran
  independent checks myself, such as predicting row counts and
  then reading them from the Delta logs.

Every decision and every failure is recorded with its reason
in docs/DECISIONS.md and docs/WHAT_BROKE.md.

## License

[MIT](LICENSE)
