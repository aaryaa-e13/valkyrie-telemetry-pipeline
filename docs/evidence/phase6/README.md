# Phase 6 evidence

The run outputs behind the Phase 6 numbers, so a reader can check them without the working logs (which are not in the repo).

**How these files were made (2026-12-23).** Each file is a copy of what a run printed or saved. Two things were changed: Spark's warning lines are taken
out, and very long lists in JSON files are replaced by `<left out: N entries>`. Names of the laptop would have been replaced too, but none was
in these files. Then every file was scanned for paths of the laptop, user and host names, e-mail addresses, IP addresses, keys and raw event
payloads. What is left is one harmless sentence with the word "password" (`Postgres accepts the password from .env`, 11 times). `SHA256SUMS` lists
every file: `sha256sum -c SHA256SUMS`.

| Folder | What it is |
|---|---|
| `gate/` | the final gate on `d11e09a`. `steps.txt` has one line per step with its exit code and time. `faults.txt`: 19 faults planted in copies of the code, all red. `rules.txt`: 51 rules of the SQL broken one at a time, all red. `verify.json`: the whole verdict, from the first gate on `b690f7e` (`steps-first-gate.txt`); `verify-not-needed-again.txt` says why it still holds. `github.txt`: the runs on GitHub, with the branch that must be red |
| `patches/` | slice 6.5. `expected.md` and `expected.json` were written **before** the first run. A to D: the four patch runs. E: the bad-data run and the replay of its SEA match |
| `kills/` | slice 6.6. `fixture-*`: on the small test lake. `live-*`: with the live lake's rows, in scratch databases |
| `speed/` | 1,000,000 generated events, before and after the fix (D6.3b) |
| `actions-without-a-player*.txt` | each kill, death and purchase whose player is not known, with its reason: before the live runs, and on the final lake |
| `incomplete-matches.txt` | the 59 incomplete matches: each had a planted bad event |

**Notes on reading these files:**
- **Exit 2 from `make test-warehouse` means "a test failed".** `make` ends with 2 for every failed command.
- **R4 and R5 are "not checkable" in every verify of this phase:** the lake holds newer events than these runs. That is a rule of Phase 4 (D4.2), not a gap of Phase 6.
- `gate/clone.txt`: the packages came from the package manager's cache on the same laptop. A machine with an empty cache is what CI on GitHub shows.
