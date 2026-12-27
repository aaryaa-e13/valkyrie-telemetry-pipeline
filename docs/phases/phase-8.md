[README](../../README.md) · [All phases](README.md)

## Phase 8: monitoring, SLOs and alerts

**Read this first:**
- **An alert here is a line in a file.** Nobody is called: a mail or a chat would need somebody's address and a secret in the project.
- **It watches from the same laptop.** When the laptop sleeps or is off, the monitoring is too: the graphs have a hole, and no alert fires.
- **Two of five promises were missed in the two-hour run:** the job's memory and the recovery after a kill (below). Nothing was lost or doubled.
- **11 of 13 alerts are proven on a planned fault, one run each,** two of them in Phase 5 (below). The other two fired by themselves, and they were right: `JobMemoryHigh` in the two hours, and `DiskLow` for 15 seconds in Phase 5's live run.

### What it does

- **An exporter** reads Kafka, the job's status files, the Delta logs, gold's runs and the warehouse every 15 s and gives numbers to Prometheus. It writes nothing (D8.1).
- **A number that is not known is left out, never written as 0.** When Kafka is silent there is no lag, and not "lag 0".
- **A small sampler on the laptop** sees what no container can: memory of the containers, Airflow's services, leases, the disk.
- **13 alert rules.** Each has three tests with planted numbers: it fires, but not too early; it stays quiet; it clears (D8.2).
- **A service that somebody stopped is no fault.** `make spark-up` and `make spark-stop` leave a note of what should run; the same for Postgres and Airflow.
- **Four dashboards:** Overview, Pipeline, Resources, Warehouse. They are files in the repo, made by a program, and Prometheus' own tool checks each of their questions (D8.3).
- **On GitHub the Spark image gets three tries, a test gets one** (D10.4).

![Overview: the two hours with three kills. The three peaks are the kills; the red bars are the memory alert](../evidence/phase8/overview.png)

### How to run it

| Command | What it does |
|---|---|
| `make monitor-up`, `make monitor-status`, `make monitor-stop` | the exporter, the sampler, Prometheus (http://127.0.0.1:9090) and Alertmanager |
| `make grafana-up`, `make grafana-stop` | the dashboards on http://127.0.0.1:3000, only when you want to look |
| `make test-alerts` | every rule against planted numbers (needs Docker, half a minute) |
| `make smoke-alerts POINT=JobDown` | one real fault: it must fire its alert, clear after the repair, and fire no other. **It breaks the running pipeline for some minutes** |
| `make soak` | two hours of events at normal pace with three kills, then the SLOs |

### The promises (SLOs), and what was measured

Two hours at normal pace, 1,568 events, the job killed three times with SIGKILL (`make soak`, D8.5):

| Promise | Target | Measured | |
|---|---|---|---|
| Fresh | no message waits over 120 s in 99 % of the time | 100 %; the longest wait was 90 s | met |
| Recovers | nothing waits 180 s after a kill, in 95 % of the kills | 188, 242 and 98 s | **missed** |
| Clean | no valid message is refused | 0 refused | met |
| Within memory | the job stays under 2.8 of its 3 GiB | 2.891 at the highest, over the line 11 % of the time | **missed** |
| Released | a gold run is released within 30 min | no gold run ended in these two hours. The one of the quiet run took 33 s | not judged |

- **Memory is a real miss,** the highest that the job has ever reached here. It comes first in the next phase.
- **"Recovers" also asks a poor question.** Events come all the time, so "nothing waits" is rare even without a kill: 7 % of the calm moments would miss it too. The backlog of each kill was gone after 90 to 95 s. That reading was chosen
  after the run, so it does not count.

The targets were written down on 2026-12-22, before anything was measured. No target was changed afterwards.

### Alerts on real faults

`make smoke-alerts` breaks one thing in the running pipeline. The seconds include the time that the rule waits on purpose.

| Alert | What was broken | Fired after | Cleared after the repair |
|---|---|---|---|
| `PostgresDown`, `JobDown` | killed with SIGKILL | 84 s, 93 s | 16 s, 20 s |
| `KafkaDown` | stopped | 76 s | 14 s |
| `DataNotFresh` | the job slowed down to 3 % of one processor | 209 s, 180 of them on purpose | 56 s |
| `DeadLetters` | bad data sent | 3 s | 10 min: that is how far it looks back |
| `StaleLease` | a replay killed while it held the lake's lease | 631 s, 600 of them on purpose | at once |
| `TopicRecreated` | a scratch topic deleted and made again | 18 s | 24 s |
| `AirflowDown` | everything of Airflow killed | 145 s, 120 of them on purpose | 22 s |
| `MonitoringBlind` | the exporter stopped | 89 s | 24 s |

In these nine runs no other alert fired. In a quiet run of 20 minutes, with everything at work at once, none fired at all.

**Two faults did not work, and that is our mistake, not the alerts':** the planned fault for `ManyLateEvents` makes too few late events for its rule, and the script for `NotReleased` had an error, so its fault never happened. The script is
corrected, but neither run was repeated to get a green table (D8.4). *Phase 5:* with a stronger fault `ManyLateEvents` fired after 4 s and cleared 10 minutes later. `NotReleased` fired after 1,807 s, as its rule of 30 minutes wants, and cleared with the next compare.

### The final gate (Phase 8)

At `f42a811`, 24 December 2026 (`docs/evidence/phase8/gate/`):

| Check | Result |
|---|---|
| Lint; unit tests in UTC and in Kolkata time | ok; 1793 passed in both |
| Every alert rule and every question of the dashboards, by Prometheus' own tool | exit 0: 13 alerts and 3 helper rules, 52 questions |
| DAG tests; real DAG runs, one of them against the real `make verify` | 14 passed; 9 passed |
| Warehouse tests, with the exporter's login that is refused on every planted write | 167 passed |
| The Spark suite and the 18 kills of Phase 7 | not run again: nothing under `streaming/`, `common/`, `warehouse/` or `airflow/` and nothing in the Spark image has changed since |
| A fresh clone at `961498e`, with the commands of this README only | exit 0 at every step; 1793 tests passed; monitoring and dashboards up and down again. The Python packages came from this laptop's cache |

### Known limits (Phase 8)

- **15 seconds of sight.** A fault that is shorter than one look can be missed.
- **"Oldest waiting message" is up to 15 s too low,** and starts again when the exporter does.
- **One laptop, one small lake.** Two hours are no month: the SLOs say how this run went.
- **Start the monitoring from one folder only.** A second copy of the project uses the same containers and the same history. After the fresh clone `DeadLetters` fired for 1,216 old messages (D8.6).
- **`make monitor-status` can show an alert that is over** for up to 5 minutes after a restart of the monitoring.
