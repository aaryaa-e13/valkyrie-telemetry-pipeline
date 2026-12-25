# Phase 8: evidence

Outputs of the runs, as they were written. Changed only: names of folders, user and host, and lists over 60 entries are shortened.
`SHA256SUMS` has a checksum of every file: `sha256sum -c SHA256SUMS`.

| File | What it shows |
|---|---|
| `gate/steps.txt`, `gate/*.txt` | The full gate, and the fresh clone. The first `test-airflow` ended with exit 2 before any test: Airflow was not installed in that folder. After `make venv-airflow` the fast part ran again from the start |
| `live/expected.md` | What I expected of the first start, the quiet run, each of the 11 faults and the two hours, each written before it, with the corrections in between |
| `live/memory-10min.txt` | The memory of the monitoring, every 15 s for 10 minutes |
| `live/quiet.txt` | The quiet run: 20 minutes with everything at once, one DAG run, no alert |
| `live/points.txt` | One line per fault, also for the attempts that did not start |
| `live/point-*.txt`, `live/point-*.json` | Each fault: the proof that it happened, when the alert fired, when it was in the file, when it cleared, and every other alert |
| `live/soak.txt`, `live/soak-counts.txt` | The two hours with 3 kills, and the promises, met or missed. "Released: met" says nothing: no gold run ended in them |
| `live/soak-look.txt` | A second look afterwards, with questions to Prometheus: the waiting time around each kill, the same measurement without a kill, the job's memory per 10 minutes. It changes no verdict |
| `live/verify-*.json` | `make verify` after the faults and after the two hours |
| `overview.png`, `pipeline.png`, `resources.png` | Grafana's dashboards over the two hours. "1 silent source" is Postgres, stopped for verify |
| `warehouse.png` | The same in the quiet run, with Airflow and Postgres running |

**Which commit:** the faults ran at `46206dc`, except where a file says something else. What changed after it is in D8.4.
