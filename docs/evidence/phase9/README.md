# Phase 9: evidence

Outputs of the runs, as they were written. Changed only: names of folders, user and host.
`SHA256SUMS` has a checksum of every file: `sha256sum -c SHA256SUMS`.

| File | What it shows |
|---|---|
| `gate/steps.txt`, `gate/lint.txt`, `gate/test-unit-*.txt` | Lint, and the unit tests in two time zones |
| `gate/dashboard.txt`, `gate/warehouse.txt` | The dashboard's and the warehouse's tests |
| `gate/fresh-clone.txt` | A new clone and only commands that the README names; the pages were opened over Streamlit's own connection |
| `gate/planted-faults.txt` | 17 faults, planted one at a time in copies of the code, and the test that caught each |
| `live-champions.png`, `live-matches.png`, `live-players.png` | The live warehouse on 26 December 2026, build 22. It holds much test data: most matches have two players |
| `example-champions.png`, `example-matches.png`, `example-players.png` | The snapshot that lies in the repo: 240 matches made by the simulator for the tests |

Every match, player and champion in the pictures is invented.
