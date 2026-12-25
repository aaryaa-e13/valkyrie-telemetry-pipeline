# What I expect of slice 8.0, written 18:04 UTC on 24 December, before the first start

- The job is stopped, Kafka and Postgres run, Airflow is stopped. All three "stopped" are on purpose, so **no alert may fire**.
- After `make monitor-up` all five targets answer within a minute, except Spark's own page: the job is stopped. The six sources of the exporter: Kafka, lake, gold runs, warehouse, host answer; the job too, from its last
  status files.
- Numbers: Kafka 23,745; bronze 23,745; silver 21,011; late 1,697; dead letters 1,138; gold run 31 in the lake and released; load 11, build 16; 228 rows in player_flags.
- Memory after 10 minutes: about 0.5 GiB for the four containers without Grafana, about 0.8 with it. The limit is 1.1.
- Nothing under `data/` and no row in Postgres changes.

## Slice 8.0, afterwards (18:24 UTC)
- Memory: 325 MiB at most with Grafana, 210 without. Less than I expected (800 and 500).
- I wrote "five targets". There are two: our exporter and Spark's own page.

# The quiet run, written 18:25 UTC, before it
- Everything runs at once, without Grafana: Kafka, the job, Postgres, Airflow, the monitoring. New events come (`make sim-local`), then one DAG run by hand that has them to do. 20 minutes.
- **No alert fires.** The run is green, every step in one try. Gold run 32, load 12, build 17.
- Memory of everything together stays under 6 GiB (limits: 8.6 GiB while gold works).

# The 11 faults, written 18:25 UTC, before the first one
By design an alert fires after its rule's time; then come up to 60 s for scrape, evaluation and sending.

| Order | Alert | Fault | Fires after | Others that may fire |
|---|---|---|---|---|
| 1 | PostgresDown | SIGKILL for Postgres | 60 to 100 s | none |
| 2 | JobDown | SIGKILL for the job | 60 to 100 s | none |
| 3 | KafkaDown | `docker stop` for the broker | 60 to 100 s | DataNotFresh; I expect it does not, because nothing new can arrive |
| 4 | DataNotFresh | the job gets 3 % of one processor | 180 to 220 s | none. The one I am least sure of: at 3 % the job may still be quick enough |
| 5 | ManyLateEvents | `make sim-late` | at once to 60 s | none |
| 6 | DeadLetters | a run with bad data | at once to 60 s | ManyLateEvents |
| 7 | StaleLease | SIGKILL for a replay that holds the lease | 600 to 650 s | none |
| 8 | TopicRecreated | the scratch topic is deleted and made again | at once to 60 s | none |
| 9 | NotReleased | one wrong row between build and compare | 1800 to 1840 s | none |
| 10 | AirflowDown | everything of Airflow killed, no restart | 120 to 160 s | none |
| 11 | MonitoringBlind | the exporter is stopped | 60 to 100 s | none |

- Each clears within 2 min after its repair; the two that look back 10 minutes within 12 min.
- Afterwards `make verify LAYER=all` with `--gold --all-replays` passes.

## The 11 faults, afterwards (20:53 UTC)
- Nine proven, each inside the seconds that I had written down. Also the one that I was least sure of (DataNotFresh, 209 s).
- ManyLateEvents: the fault makes too few late events for its rule (about 6 %, the rule asks for 10 %). I should have seen that on paper.
- NotReleased: my script forgot the load's number, so the fault never happened.
- Not written down before: without Kafka the job ends too (known since D4.8), so JobDown came after KafkaDown.

# The two hours, written 20:53 UTC, before they began
- 1,568 events of 240 matches at normal pace, seed 8500; SIGKILL for the job at the minutes 17.1, 75.2 and 98.1, started again at once. Nothing else runs: no DAG, no gold, no Grafana.
- **Fresh:** met. After a kill the job is back in under 90 s, so no message waits over 120 s. If one kill hits a slow start, it is missed: 99 % of two hours allows 72 s.
- **Recovers:** 60 to 120 s for each kill. **Clean:** 0 refused rows. **Within memory:** a peak of 1.5 to 2.3 GiB of the 2.8.
- **Released:** nothing to judge, because no gold run ends in these two hours. If the table says "met", it says nothing.
- No alert fires: `JobDown` waits 60 s, and the job runs again before that.
- Kafka and bronze grow by exactly 1,568. Silver and the late table together grow by 1,568 too. Dead letters stay the same.
- Afterwards `make verify LAYER=all` with this run's manifest, `--gold --all-replays`, passes.

## The two hours, afterwards (23:30 UTC)
- **Fresh:** met, as expected. The longest wait was 90 s.
- **Recovers: missed.** 188, 242 and 98 s, and I had expected 60 to 120. The backlog was gone after 90 to 95 s, but my program asks for "nothing waits", and with events all the time that is rare even without a kill.
- **Within memory: missed.** 2.891 GiB, and I had expected 1.5 to 2.3. This is the surprise of the evening: I had looked at short runs only.
- **An alert fired, against my expectation:** `JobMemoryHigh`, three times. It was right.
- **Clean, Released:** as expected; "Released" says "met" and means nothing.
- Kafka, bronze and silver grew by 1,568 each. The dashboard says 1,565 on time and 3 seen before: the first kill came after batch 567 had written its 3 rows and before its note, so the next try found them there. I had not thought of this.
- Verify passed.

# Two alerts after the fresh clone, written 23:49 UTC, while they fire
- The fresh clone used the same containers and the same Prometheus history as the real folder, with an empty lake. So the number of refused messages went 1,216, 0, 1,216, and `DeadLetters` takes the last step for 1,216 new ones.
- **If that is the reason,** it clears by itself about 10 minutes after the last step, at 23:56:10, give or take half a minute.
- `MonitoringBlind` was right in the clone (there is no job). Here Prometheus' own list of rules does not have it any more; `make monitor-status` shows it for up to 5 minutes after the stop of 23:45:31, so until about 23:50:30.

## Afterwards (23:56 UTC)
- `MonitoringBlind` left the list at 23:50:27, as written down.
- `DeadLetters` cleared by itself at 23:55:20, 50 s before my time and outside my half minute. I had counted from the step up. The rule looks back 10 minutes, so what counts is the clone's last "0", noted at 23:45:20.174. That fits to the second.
