[README](../../README.md) · [All phases](README.md)

## Phase 9: the dashboard

**Read this first:**
- **The game is invented, and a coin decides who wins.** So the win rates say nothing about a champion. They show that the intervals are right: about 95 of 100 should hold 50 %.
- **A flag on the page "Players to look at" is a hint, not a verdict.** A very good player looks the same.
- **Nothing is online.** There is a start file for a public page, tested on this laptop only. *Phase 10c:* now it is online, at https://valkyrie.streamlit.app, and it follows main.

![Champions: win rates with their 95 % intervals, from the live warehouse on 26 December 2026](../evidence/phase9/live-champions.png)

### What it does

- **Three pages about the newest released warehouse:** win rates by champion and patch, single matches with their ten players, and players with a flag.
- **The strip on top** says which release the numbers are from, how old it is, and whether every column equals Spark's gold. *Phase 10c:* the saved snapshot has one sentence about the project there instead (D9.7).
- **It never mixes two releases.** dbt replaces the tables while somebody reads. The dashboard asks which build is released, reads, and asks again. If the two answers differ, it shows the last good numbers and says why (D9.2).
- **It cannot hold up a build:** a login of its own that may only read, short connections, and time limits (D9.1).
- **A number that is not known is shown as "not known",** never as 0.
- **A second source without Postgres:** one release as Parquet files in `dashboard/snapshot/`. It takes only the simulator's matches and refuses everything else (D9.4). The one in git holds 3,667 simulated matches: 99,888 messages that went through the whole pipeline on 26 December 2026, with 152 cheaters among 3,667 players; the rule found 114 of them and flagged nobody else (pictures in `docs/evidence/phase10b`).

### How to run it

| Command | What it does |
|---|---|
| `make venv-dashboard` | once: Streamlit and its packages in an environment of their own, about 0.4 GB |
| `make dashboard` | http://127.0.0.1:8501, on this laptop only. Ctrl+C ends it. Postgres must run (`make warehouse-up`) and hold a release (`make warehouse`) |
| `make dashboard DASHBOARD_SOURCE=snapshot` | the same pages without Postgres |
| `make dashboard-snapshot` | writes the snapshot from the newest release |
| `make test-dashboard` | the dashboard's tests, in databases of their own (about 2 minutes; needs `make venv-dbt` too) |

For a public page a hosting service would run `streamlit run dashboard/public/app.py`. That file shows the snapshot only and needs no database driver (D9.6).

### What is tested, and how

- **Every number on every page against SQL,** for Postgres, for the snapshot, and for a warehouse with odd rows.
- **A whole pipeline between two reads,** a build that starts between them, no release at all, a missing table, Postgres off, a wrong password (never printed). While two builds ran, each release had exactly one set of numbers.
- **The two ways of reading that look right and are wrong** are tests too, so nobody has to believe D9.2.
- **The public page** is started in a bare copy of the repo with Streamlit's own command, and opened over Streamlit's own connection.
- **17 faults planted in the dashboard's code:** 17 caught.

### The final gate (Phase 9)

At `17ad1c0`, on 26 December 2026. The outputs are in `docs/evidence/phase9/`.

| Check | Result |
|---|---|
| `make lint`, `make test-unit` in UTC and in Kolkata time | all pass, 2,004 unit tests each time |
| `make test-dashboard` | 143 passed, on Postgres containers of its own |
| `make test-warehouse` | 167 passed |
| A fresh clone, only commands that this README names | all pass; the three pages opened over Streamlit's own connection |

### Known limits (Phase 9)

- **A release's tables are read whole and kept in memory.** One million events take 2.4 s once, then 0.02 s per click, and 315 MB. About 5 million should be the end, because a statement may take 10 s (not measured).
- **The page does not refresh by itself.** A click or a reload asks for the newest release.
- **The live warehouse cannot be made into a snapshot:** 9 of its rows have the player "0", from tests that send odd data on purpose. The rule stays strict.
- **The live warehouse holds much test data:** most matches there have two players, and one starts in the future.
