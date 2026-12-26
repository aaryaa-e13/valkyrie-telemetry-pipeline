# Phase 10b: evidence

Outputs of the night of 26 December 2026, as they were written. Changed only: names of folders, user and host.
`SHA256SUMS` has a checksum of every file: `sha256sum -c SHA256SUMS`.

| File | What it shows |
|---|---|
| `steps.txt` | every run of the night with its time, the free space before it and its result |
| `speed/1m-*.json`, `speed/5m-final.json` | catching up on 1 and on 5 million messages: every batch, processor, memory, disk |
| `speed/r*.json` | a steady rate of 50 to 1,000 events a second: how long an event needs |
| `counts.txt` | Spark SQL's own count of each lake against what was sent; it imports nothing from the job |
| `gold-and-warehouse.txt` | gold, load, dbt, compare and release at 100,000, 1 and 5 million messages; the last one failed in dbt |
| `postgres-restart.txt` | why it failed: Postgres' log, and the same on two throwaway containers |
| `one-batch.txt` | where the time of one silver batch goes, versions of the job side by side |
| `public-champions.png`, `public-matches.png`, `public-players.png` | the snapshot that lies in the repo: 99,888 simulated messages that went through everything up to the release |

Every match, player and champion here is invented.
