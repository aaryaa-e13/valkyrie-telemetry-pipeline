# Phase 7: evidence

Outputs of the runs, as they were written. Changed only: names of folders, user and host, and lists over 60 entries are shortened.
`SHA256SUMS` has a checksum of every file: `sha256sum -c SHA256SUMS`.

| File | What it shows |
|---|---|
| `gate/steps.txt`, `gate/*.txt` | The full gate on the last code commit: lint, unit tests in two time zones, DAG tests, warehouse tests, real DAG runs, all 18 kills, the lease's four Spark test files |
| `kills/expected.md` | What I expected of each kill, written before the runs |
| `kills/runs-1-to-3.txt` | The first three full runs. The fourth is `kills/run-4.txt` (commit 9, all green), the fifth `gate/test-airflow-kills.txt` (commit 10, all green). In the third P11 is red: the API server started last, and a task gave up after 5 requests |
| `kills/p11c.txt` | The case made from that: green with 10 requests, red with 5. My script printed "NOT RED AS EXPECTED" for the second one: pytest had shortened the list of tries that the script looked for. The case itself is red, with the tries failed, failed, success |
| `faults/*.txt` | Planted faults, each of which must turn its own check red |
| `live/expected.md` | What I expected of each live run, written before it, with the corrections in between |
| `live/backup.txt` | The backup before the first one, every checksum compared a second time |
| `live/*-expected.json` | Row counts written down before each live run |
| `live/*-check.txt` | The same counts afterwards, `ops.status`, and E1 to E5 |
| `live/run*.txt` | Each step of each DAG run: tries, states, seconds |
| `live/run3-kill.txt` | The SIGKILL second by second: what was left of the try, and when |
| `live/verify.json` | `make verify ... --gold` after the last run, with Postgres stopped |
| `live/smoke-gold.txt`, `live/smoke-faults.txt` | The two live tests that use the changed lease |
| `page-*.png` | Airflow's page |

**Which commit:** the live runs and the lease's Spark tests ran at `0f2edde`, everything else in `gate/` at `9dc9c56`, one line later (D7.5).
`page-2.png` is cut off below the tries: the log under it showed a folder with a user's name.
