# What I expect of the live runs (part 7), written 16:02 UTC on 24 December, before the first one

**Order.** The mentor's text has the three DAG runs first and the two smokes after them. I do it in another order: the run with SIGKILL comes last. Reason: without new events gold only says "up to date" and is
done in seconds, so there would be no "middle". The smokes bring the new events.

| Step | I expect |
|---|---|
| 1. The DAG is switched on | One run starts at once, for the last 03:00 UTC. gold: "up to date" (nothing new since run 28). load: load 10 is there already, no new one. build, compare, release: build 14, released. Every step in one try. No new row in raw.loads, no flag changes |
| 2. One run by hand | the same: build 15, released |
| DAG off, `make airflow-stop` | nothing of Airflow and no container of gold is left |
| 3. `make smoke-gold` | PASS. It ends with the job stopped |
| 4. `make smoke-faults`, point `replay_after_start` | PASS. It leaves the job running and a few events that are not in gold yet, so `make spark-stop` |
| 5. DAG on, one run by hand, SIGKILL for gold's task 15 s after its container started | The task and the wrapper are gone within 5 s. **The container works on,** because it is Docker's and not the task's. The task is "up for retry". The next try comes after 120 s. Gold needs about 60 s on this lake, so the container has finished by itself by then: the next try takes the dead run's lease over and says "up to date". Then one new load, build, compare, release. Gold's list has one new run, not two |
| 6. The other way 5 can go | If the container is still at work after 120 s, the next try stops it and does gold again. That is right too |
| 7. Postgres and Airflow stopped, `make verify ... --gold` | PASS; `R15` "not checkable", as in 6b.5 |

The counts for each run are in `*-expected.json`, made from silver and late themselves before the run.

## Added 17:07 UTC, before step 5 (the run with SIGKILL)

- **Corrected from steps 1 and 2:** gold with nothing new takes 35 to 49 s, not seconds, because it starts Spark to find that out.
- So I kill **25 s** after the container started, not 15: by then Spark is up and the work has begun.
- Switching the DAG on again starts **no** run of its own: the run for the last 03:00 exists already.
- The new events are those of the two smokes: 193 more in raw.events (22,515 to 22,708), 10 more matches (949 to 959), 41 more player rows (5,357 to 5,398). Gold's newest run is 30, from
  smoke-gold; this run makes 31. One new load (11), one new build (16), one new release.
- The dead container finishes by itself, about 30 to 60 s after the kill. The next try comes 120 s after the first one failed, finds the dead run's lease, takes it over and says "up to date"
  after 35 to 50 s. Tries of gold: `failed, success`; every other step: one try.
- If gold's run 31 were made twice, the newest gold run would be 32, and the check would be red.
