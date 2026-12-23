# Every stop of the chaos rounds, from the evidence files in this folder

Job stops: where the stop landed, the last completed write of the silver batch in flight, silver's
planned / committed / control batch, and the seconds after the container's start.

Kafka stops: the seconds are those until the broker answered again. **Their "Landed / when" is the
PLANNED moment, not what the stop hit.** What they really hit:

- Round 5, stops 1-3: a run being sent, as planned. 14, 9 and 14 messages waited for the broker (D4.8).
- Round 5, stop 4: a running read. The batch was planned, its rows came after the outage (D4.8).
- Round 5, stop 5: the job was asking Kafka for its next batch, and waited 10.9 s to plan it (D4.8).
- Round 5, stop 6: **no read.** It came just after one: the rows were committed 0.19 s before (D4.8).
- Round 6, both: a running read. 14 of 14 and 12 of 12 messages were still unread when the broker
  answered again (D4.10).

| Round | Stop | What | Exit | Landed / when | Last write | Silver P/C/T | Seconds |
|---|---|---|---|---|---|---|---|
| 1 | 1 | job: KILL | 137 | start-up |  | 390/390/390 | 27.73 |
| 1 | 2 | job: KILL | 137 | start-up |  | 390/390/390 | 22.95 |
| 1 | 3 | job: KILL | 137 | silver batch | none | 391/390/390 | 70.47 |
| 1 | 4 | job: KILL | 137 | silver batch + bronze batch | none | 391/390/390 | 64.94 |
| 1 | 5 | job: KILL | 137 | silver batch | none | 392/391/391 | 103.42 |
| 1 | 6 | job: KILL | 137 | silver batch | late | 392/391/391 | 163.11 |
| 1 | 7 | job: KILL | 137 | silver batch | late | 392/391/391 | 74.4 |
| 1 | 8 | job: KILL | 137 | silver batch | late | 393/392/392 | 84.88 |
| 1 | 9 | job: KILL | 137 | idle |  | 393/393/393 | 79.22 |
| 1 | 10 | job: KILL | 137 | idle |  | 393/393/393 | 55.09 |
| 2 | 1 | job: KILL | 137 | idle |  | 395/395/395 | 47.43 |
| 2 | 2 | job: KILL | 137 | idle |  | 395/395/395 | 54.8 |
| 2 | 3 | job: KILL | 137 | idle |  | 395/395/395 | 73.48 |
| 2 | 4 | job: KILL | 137 | start-up |  | 395/395/395 | 6.99 |
| 2 | 5 | job: KILL | 137 | silver batch | none | 396/395/395 | 68.26 |
| 2 | 6 | job: KILL | 137 | idle |  | 396/396/396 | 95.61 |
| 2 | 7 | job: KILL | 137 | silver batch | none | 397/396/396 | 50.66 |
| 2 | 8 | job: KILL | 137 | start-up | none | 397/396/396 | 33.13 |
| 2 | 9 | job: KILL | 137 | idle |  | 398/398/398 | 80.25 |
| 2 | 10 | job: KILL | 137 | idle |  | 398/398/398 | 53.16 |
| 3 | 1 | job: TERM | 0 | silver batch | none | 400/399/399 | 51.8 |
| 3 | 2 | job: TERM | 0 | silver batch | silver | 401/400/400 | 77.59 |
| 3 | 3 | job: KILL | 137 | silver batch + bronze batch | silver | 401/400/400 | 59.73 |
| 3 | 4 | job: KILL | 137 | silver batch + bronze batch | silver | 401/400/400 | 44.96 |
| 3 | 5 | job: KILL | 137 | silver batch + bronze batch | none | 404/403/403 | 101.0 |
| 3 | 6 | job: KILL | 137 | silver batch + bronze batch | none | 404/403/403 | 45.24 |
| 3 | 7 | job: TERM | 0 | silver batch + bronze batch | silver | 404/403/403 | 60.94 |
| 3 | 8 | job: KILL | 137 | silver batch + bronze batch | silver | 404/403/403 | 47.23 |
| 3 | 9 | job: TERM | 0 | start-up | silver | 404/403/403 | 34.06 |
| 3 | 10 | job: TERM | 0 | start-up | silver | 404/403/403 | 38.01 |
| 5 | 1 | Kafka: SIGKILL, then docker start | [137] | while the simulator sends |  |  | 27.72 |
| 5 | 2 | Kafka: docker restart | [143] | while the simulator sends |  |  | 12.23 |
| 5 | 3 | Kafka: SIGKILL, then docker start | [137] | while the simulator sends |  |  | 19.23 |
| 5 | 4 | Kafka: SIGKILL, then docker start | [137] | while the job reads a backlog |  |  | 26.65 |
| 5 | 5 | Kafka: docker restart | [143] | while the job reads a backlog |  |  | 10.53 |
| 5 | 6 | Kafka: docker restart | [143] | while the job reads a backlog |  |  | 12.31 |
| 6 | 1 | job: KILL | 137 | silver batch | silver | 476/475/475 | 84.48 |
| 6 | 2 | job: KILL | 137 | start-up | silver | 476/475/475 | 34.26 |
| 6 | 3 | job: KILL | 137 | silver batch | late | 478/477/477 | 92.37 |
| 6 | 4 | job: KILL | 137 | silver batch | silver | 478/477/477 | 69.23 |
| 6 | 5 | job: KILL | 137 | silver batch + bronze batch | none | 480/479/479 | 91.99 |
| 6 | broker 1 | Kafka: docker restart | [143] | while the job reads a backlog |  |  | 16.41 |
| 6 | broker 2 | Kafka: docker restart | [143] | while the job reads a backlog |  |  | 12.08 |
