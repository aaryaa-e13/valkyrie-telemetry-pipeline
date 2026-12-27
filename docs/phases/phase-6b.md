[README](../../README.md) · [All phases](README.md)

## Phase 6b: a flag for players who may cheat

**Read this first:**
- **The cheaters are invented,** by the same author as the honest players. The numbers show that the measuring works, not that the rule would work in a real game.
- **A very good player looks the same as a cheater.** With 1 of 10 honest players simply better, 3 of 183 of them were flagged. A flag is a hint for a human, and
  nothing here acts on it.
- **Gold has no flags, so `make warehouse` does not check them** when it compares the marts with gold. What checks them: scores worked out by hand, a second
  calculation in plain Python, and a forecast of every row for the live run.

### What it does

- **The simulator can cheat** (`cheater_fraction`, off by default): a cheater takes over some of the kills of their own team. Only the run's manifest says who did
  (D6b.1).
- **The rule** (`marts.player_flags`): by chance each of five players gets one fifth of the team's kills. The score says how many standard deviations a player is
  above that, over all complete matches. 4 or more, in at least 3 matches, is a flag (D6b.2).
- **The history** (`ops.flag_changes`): one row for each flag that came or went, written in the same transaction as the release (D6b.3).

### How well it does

Fixed before the model existed: at least 65 % of the cheaters found, at most 0.2 % of the honest players flagged. Seeds 101 to 110 were used for one measurement
only (D6b.4b).

| Matches per player | Cheaters found | Honest players flagged |
|---|---|---|
| about 10 | 91 of 120 (75.8 %) | 0 of 1,880 |
| about 20, and 1 of 10 honest players is better | 119 of 120 (99.2 %) | 3 of 1,880, all three of the 183 better ones |

"0 of 1,880" does not mean "never": up to about 0.16 % would still fit.

**One live run** through Kafka, Spark and gold (seed 611: 200 matches, 5,372 messages, 200 players, 8 cheaters). Every row of `player_flags` and 19 row counts were
written down before the first message was sent, and all of them were right: 228 of 228 rows, 19 of 19 counts. 5 of the 8 cheaters were flagged and none of the 192
honest players; the three who were missed have scores of 2.8, 3.0 and 3.8 ([evidence](../evidence/phase6b/), D6b.5).

### How to run it

| Command | What it does |
|---|---|
| `python -m simulator.main --config simulator/config.cheat.yaml` | sends 200 matches with 8 cheaters to Kafka |
| `make gold`, `make warehouse` | the flags are built with the other tables |
| `python -m tests.warehouse.measure_flags 1-10` | the measurement, in scratch databases, without Kafka and Spark |

### The final gate (Phase 6b)

Run on 2026-12-24 at `94abaaf`, the last commit that changes code or tests. Outputs: [docs/evidence/phase6b/](../evidence/phase6b/).

- `make lint` and `make test-unit` (1618 passed) exit 0 in UTC and in Asia/Kolkata.
- `make test-warehouse`: 140 passed. `make test-warehouse-kills`: 13 passed.
- 27 planted faults, all red: 20 in the flags, their history and the measurement, 7 in the simulator and the manifest.
- `make verify LAYER=all VERIFY_ARGS="--gold"` after the live run, with Postgres stopped: PASS, 0 missing ids.
- On GitHub, at `906a8b4`: 14 of 14 jobs green. After it only one test, the docs, and `make dbt-docs` instead of a stored page have changed; nothing under
  `streaming/`, `common/`, `simulator/`, `docker/` or `requirements/`.

### Known limits (Phase 6b)

- **One kind of cheating.** A cheater who does something else than take kills is not seen.
- **Few matches, few answers.** 561 matches of the live lake are not scored: they are incomplete, or do not have five known players on each side. Players with fewer
  than three scored matches get no flag.
- **The forecast uses the same SQL as the live run.** It shows that nothing is lost or changed on the way through Kafka, Spark and Delta. That the rule itself is
  calculated correctly is shown by the hand-made scores and the second calculation.
- **The numbers in the section on Phase 6 are from before this run.** The lake had 749 matches then and has 949 now.
