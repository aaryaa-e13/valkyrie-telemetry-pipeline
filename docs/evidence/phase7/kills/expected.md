# Slice 7.3: what I expect, written down before the runs

Written 2026-12-24, before the first kill run, from reading Airflow 3.4.1's source and our code. Later lines are marked with their time.

How a task runs: scheduler -> worker process (the "supervisor" of the task) -> the task's process -> our command (`warehouse.pipeline`) -> dbt.
Between two tries lie 60 s (our `retry_delay`).

| Case | I expect | Why |
|---|---|---|
| P1 supervisor killed | **BAD today:** the task's process, our command and dbt live on. The scheduler sees the dead worker within seconds, calls the try failed, and starts the next one after 60 s. If the old build is still at work then, our lock refuses the new one with exit 2, and the run fails for good | Airflow does not tie the task's process to its supervisor; our `setpriv` ties only the command to the task's process |
| P1 task's process killed | our command and dbt gone in under 1 s; tried again after 60 s; healed after about 75 s | `setpriv` twice |
| P1 our command killed | dbt gone; "exit -9", tried again after 60 s | `setpriv` in `dbt_run.py` |
| P1 / P7 dbt killed | our command ends with exit 1; tried again after 60 s | D6.6, K6 |
| P2 scheduler killed during the load | systemd ends the rest of the service with SIGTERM, starts it again after 5 s. Our command dies of the SIGTERM, and the task may still report "failed, try again": healed after about 75 s. If it cannot report: 5 to 6 minutes, because the check for lost tasks runs only every 300 s | `orphaned_tasks_check_interval` is 300 by default |
| P3 Postgres killed during a build, away for 30 s | dbt fails, exit 1. Scheduler and Dag processor end and come back. If the task's report gets through: about 2 minutes. If not: 5 to 6 minutes | the report is tried 5 times, then given up |
| P4 same day twice | load says "up to date" and hands on load 2; build, compare, release run; marts equal | D6.4 |
| P8 two runs together | the second one waits as "queued" | `max_active_runs=1` |
| P10 sleep 90 s, all wake together | open which comes first: the task's sign of life (then the build just goes on) or the scheduler's check (then the try is called dead, its processes are ended by its supervisor, next try after 60 s). In both cases no second build at the same time | both are overdue when they wake |
| P10 the task wakes later than the scheduler | the try is called dead within about 10 s; when its supervisor wakes, the server answers "not running any more" (409), and it ends its processes; healed after about 80 s | heartbeat limit 60 s, check every 10 s |
| P11 power off | **slow today:** the new scheduler looks for lost tasks at its start, but the old one's last sign of life is younger than 30 s, so it does nothing, and looks again only after 300 s. About 6 minutes | the same interval. Then the next try starts at once, without the 60 s |
| P12 human while a DAG step runs | the human is refused: exit 2, "another warehouse run is working". The DAG run succeeds | the pipeline's lock |
| P12 human between two steps, nothing new | nobody is refused; the DAG builds the same load again and releases it again | |
| P12 human between two steps, newer gold | the DAG's build is refused, exit 2, one try. Page: build failed, compare and release "upstream failed", run failed. The human's newer release stays | "the marts were built for load 2 already" |
| P12 human still at work when the DAG's next step starts | the DAG's step is refused, exit 2, one try, run failed. The human's run is released | the same lock, the other way round |

Planted faults: no `setpriv` -> P1 "task" red. `max_active_runs=2` -> P8 red. Exit 2 like exit 1 -> P12 "newer gold" red (up_for_retry). Heartbeat limit 300 -> P10
"wakes later" red (nobody calls the try dead).

## Added 12:29 UTC, still before the first kill run: what M1 (busy) and M2 (process group) change

| Case | I expect now |
|---|---|
| P12 human while a DAG step runs | the human is turned away with exit **1**, "busy". The DAG run succeeds, build in one try |
| P12 human still at work when the DAG's next step starts | the DAG's build ends with exit **1**, "busy"; the page shows "up_for_retry", not "failed". The human's run is released. After 60 s the next try builds the same load again; the run succeeds; load 2 is released twice |
| P12 human between two steps (same, newer gold) | no change: nobody is turned away; or the DAG's old build is refused with exit 2, one try |
| P10 the task wakes later | Airflow's SIGTERM reaches only the task now, which passes it on from the bottom up: dbt, our command. Gone in about 1 s, well under 5 s |
| P1, P2, P3, P11 | no change: SIGKILL gives nobody time to pass anything on, so `setpriv` and `die_with_parent` do the work |
| Fault "no setpriv" (P1 task) | red: the command has a group of its own and lives on |
| My two extra faults, which show Airflow as it is without 7.3 | P1 supervisor: the task, our command and dbt live on. P11: heals after about 5 to 6 minutes instead of under 2, so the 240 s limit turns it red |

## Added 12:58 UTC, before the second run: what the first run showed (13 of 15), and what I expect from the second

| Case | First run | Cause | I expect now |
|---|---|---|---|
| P2 | **red:** the scheduler was not back after 60 s | Airflow's idle workers ignore SIGTERM, so systemd waited its default 90 s | `TimeoutStopSec=15`: the scheduler is back after about 20 s; healed after 60 to 80 s |
| P3, P11 | green, but the second try failed too: `duplicate key ... builds_pkey` | only in a database that was copied from a template, as my tests do: after a crash its sequence gives out the same number again. Shown with a Postgres of its own: a normal database went on with 35 | two tries. Next try soon after Postgres or Airflow is back, without the 60 s: healed after 15 to 30 s |
| P8 | **red**, by my own check: it wanted "first try" from gold too, which this test only marks as done | the test | the second run waits as "queued", every step in one try |
| all others | as expected | | no change |

## Added 13:41 UTC, after the first planted faults: two settings were not proven

What the faults showed, checked in Airflow's source and log:
- The heartbeat limit looks only at tasks of the *same* scheduler process. After sleep the scheduler also calls itself dead (silent for over 30 s) and gives its own task back at once. Both checks run in
  the same second, and luck decides which one comes first. If the second one does, the next try starts next to the old build and is "busy"; the third one heals. So P10 may take 2 or 3 tries.
  With the limit at 300 s it healed as well: P10 does not prove that setting.
- P11 with 300 s between two looks was green: the start commands took 38 s, so the first look already found the lost task. P11 does not prove that setting either.

Two new cases, one for each setting. I expect:
| Case | I expect | With the default setting |
|---|---|---|
| P10b: only the task hangs (its four processes get SIGSTOP; the scheduler and Postgres go on) | called dead after 60 to 75 s, "up for retry"; after waking nothing is left within 5 s; two tries; healed about 72 s after it was called dead | not called dead within 100 s: red |
| P11b: the whole scheduler service gets SIGKILL, everything else goes on | systemd starts it after 5 s. Its first look comes too early (under 30 s), the second one finds the task: next try after 35 to 45 s, healed after 45 to 60 s, two tries | the second look comes after 300 s, so not healed within 240 s: red |

## P11c, written 15:17 UTC on 24 December, before its first run
- Everything is killed; 35 s later the start commands run, but the API server is held for 25 s before it opens its port.
- With 10 requests: exactly two tries, `failed, success`. Healed 15 to 100 s after the API server may start: it needs about 10 s itself, and the task's pauses between two requests have grown
  to up to a minute by then. Nothing of the first try is left, one build at a time, E1 to E5.
- Planted fault, 5 requests as before: three tries, `failed, failed, success`, so the case is red because of the list of tries.
- For the full run of 18 cases: P11 itself in two tries.

## Added 17:25 UTC on 24 December, before the full run on commit 10 (the command has an empty input)

- No case changes: in all 18 the killed try's own processes were gone at once, and only gold's container could hold the channel. This suite marks gold as done.
- All 18 green, the same tries as before, healing times in the same ranges; Postgres killed: 12 to 40 s, as the fourth run explained.
