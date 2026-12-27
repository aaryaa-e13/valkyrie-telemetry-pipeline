[README](../../README.md) · [All phases](README.md)

## Phase 7: Airflow runs the batch steps

**Read this first:**
- **For one pipeline on one laptop a systemd timer would be enough.** Airflow is here because a team with many pipelines needs one place to see them, and because a run that was killed
  then shows which step it was.
- **It runs only while the laptop is on, awake, and logged in.** Phase 8's monitoring sees an Airflow that is down, but it runs on the same laptop: when the laptop sleeps, nobody notices.

### What it does

- **One DAG, `gold_warehouse`:** gold, load, build, compare, release, every night at 03:00 UTC. Each step is a command that also works without Airflow (D7.2).
- **Correctness is in the commands, not in Airflow.** They refuse, they hold their own locks, and only a build that was found equal to gold is released. Airflow adds the order, the tries, the
  history and the page.
- **"Busy" and "refused" are two answers.** Somebody else at work: exit 1, tried again after a minute. A mistake that trying again cannot heal: exit 2, never tried again (D7.2b).
- **A killed step leaves nothing at work:** its processes die with it, and the next try stops the container of a dead gold run (D7.2c, D7.4b).
- **A step and `make verify` never run side by side,** because together they need more memory than the laptop has (D7.4).

![The runs in Airflow's page](../evidence/phase7/page-1.png)

### How to run it

| Command | What it does |
|---|---|
| `make venv-airflow` | once, after `make venv venv-dbt`: installs Airflow in an environment of its own |
| `make airflow-up` | starts it on http://127.0.0.1:8080 and says where the password is. The DAG is off at first |
| the switch next to the DAG's name | turns it on. **One run starts at once,** for the last 03:00 that was missed |
| `make airflow-status`, `make airflow-stop` | is it running, how much memory; stop it with everything that it started |
| `make test-airflow` | tests of the DAG itself, in seconds, without a running Airflow |
| `make test-airflow-runs`, `make test-airflow-kills` | the tests with a real Airflow, on the test lake (about 3 and 29 min) |

### What is tested, and how

18 cases on a real Airflow, on the test lake. After each one: the marts equal an undisturbed build, row by row, one row per load, and never two builds at once (D7.3).

| What is killed in the middle of a build | Healed after (lowest and highest of all green runs) |
|---|---|
| Airflow's supervisor of the task, the task, our command, or dbt | 71 to 74 s, 60 s of them our pause between two tries |
| the scheduler | 75 to 76 s; the whole scheduler service: 50 to 51 s |
| Postgres | 12 to 37 s after it is back. The scheduler gives up while its database is gone, and how soon systemd brings it back is luck |
| nothing, but the laptop sleeps for 90 s | 12 to 73 s after it wakes |
| everything at once, then the documented start commands | 14 to 42 s after Airflow is up again; 39 to 88 s when the API server is the last to be ready (D7.3b) |

**On the live lake** (D7.5), each time with the expected numbers written down before: one run by the schedule, one by hand, and one whose gold task got SIGKILL in the middle of the work. That one
healed by itself in 3 min 47 s, with one new gold run and not two. Afterwards the marts were equal to gold, and `make verify --gold` passed. The DAG is switched off again.

![The killed run: gold needed two tries](../evidence/phase7/page-2.png)

### The final gate (Phase 7)

At `9dc9c56`, 24 December 2026 (`docs/evidence/phase7/gate/`):

| Check | Result |
|---|---|
| Lint; unit tests in UTC and in Kolkata time | ok; 1678 passed in both |
| DAG tests; real DAG runs | 14 passed; 9 passed |
| Warehouse tests | 146 passed |
| All 18 kills in one go | 18 passed, 29 min |
| The lease's four Spark test files | 48 passed, at `0f2edde`: nothing under `streaming/` changed after it |
| A fresh clone, with the commands of this README only | exit 0 at every step; 1678, 14 and 9 tests passed; Airflow up and down again. The Python packages came from this laptop's cache |

The live runs were made at `0f2edde`. Commit `9dc9c56` came out of them: one line in how a step starts its command (D7.5).

### Known limits (Phase 7)

- **Sleep and power cut are imitated** (SIGSTOP and `docker pause`; SIGKILL of everything in the same second). No real standby was tried.
- **One Postgres for the warehouse and for Airflow's own notes.** When it is down, nothing runs and the page is silent.
- **The lock against `make verify` does not cover the smoke and chaos scripts.** They call verify's module themselves; stop Airflow before them (D7.4).
- **Stopping a dead run's container was shown with a stand-in only.** In the live kill gold had finished before the next try came (D7.5).
- **A human who runs a newer gold run between two steps makes the DAG's run fail.** That is right, because the newer release stays, but the page shows a red run (D7.3, P12).
