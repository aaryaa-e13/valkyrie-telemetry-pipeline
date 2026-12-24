# Phase 6b evidence

The run outputs behind the Phase 6b numbers, so a reader can check them without the working logs (which are not in the repo).

**How these files were made (2026-12-24).** Each file is a copy of what a run printed or saved. Changed: paths of the laptop are replaced by `<repo>` and similar words, Spark's
warning lines are taken out, and very long lists are replaced by `<left out: N entries>`. Then every file was scanned for paths, user and host names, e-mail addresses, IP addresses, keys
and raw event payloads. `SHA256SUMS` lists every file: `sha256sum -c SHA256SUMS`.

| File or folder | What it is |
|---|---|
| `measurement-seeds-101-110.txt` | the one measurement: how many cheaters are found, how many honest players are flagged (D6b.4b) |
| `live/forecast.json` | every row of `player_flags` and every row count, written **before** the first message was sent (`written_at`) |
| `live/check.txt` | the same after the run: before, forecast, found; then the flags against the manifest |
| `live/live_run.py.txt` | the script that wrote the forecast and compared it |
| `live/send.txt`, `job.txt`, `gold.txt`, `warehouse.txt` | the live run, step by step (`image.txt`: the new Spark image) |
| `live/manifest-cheating.json` | the part of the run's manifest that says who cheats |
| `live/verify.json` | the whole verdict of `make verify LAYER=all VERIFY_ARGS=--gold`; `containers-at-verify.txt` shows that Postgres was stopped |
| `gate/` | the final gate on `94abaaf`. `steps.txt` has one line per step with its exit code and time. `faults-*.txt`: 27 faults planted in copies of the code, all red |

**Notes on reading these files:**
- **R15 is "not checkable" in `verify.json`:** the rule is about bad copies of good events, and this run sent none.
- **The forecast uses the same SQL as the live run.** It shows that nothing changes on the way through Kafka, Spark and Delta, not that the rule itself is right (D6b.5).
- **The Python error in `live/image.txt`** is mine: I asked the image for a module that it does not contain. The line below it is the right question.
