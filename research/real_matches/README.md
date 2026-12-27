# Real matches through the pipeline (backfill)

> VALKYRIE isn't endorsed by Riot Games and doesn't reflect the views or opinions of Riot
> Games or anyone officially involved in producing or managing Riot Games properties. Riot
> Games, and all associated properties are trademarks or registered trademarks of Riot
> Games, Inc.

*Backfill: old data goes through a pipeline that was built for "now".* This folder is fenced off:
VALKYRIE's own game stays invented, and nothing here writes to its topic or tables.

**Done: slice R.1, the translator.** It turns the two saved files of a match (summary and timeline)
into our five events. It uses no network and no Kafka, writes no file and prints counts only.

```bash
.venv/bin/python -m research.real_matches.translate --raw realdata/raw
```

**Done: slices R.2 to R.4, the run through Kafka, Spark, gold and a warehouse** (DR.4, [the numbers](../../docs/evidence/real-matches/)). The result is below.

| Program | What it does |
|---|---|
| `python -m research.real_matches.send` | sends whole matches to the topic `real-matches`, sorted by time, and writes a manifest for verify. No call to the matches' API |
| `python -m research.real_matches.check_private` | searches every file, log and table that the pipeline wrote for real ids and names, and tests itself with planted ones |

No player of a real match gets a score or a flag: the warehouse leaves out every match whose code begins with `rm_`.

## What it does

| Real data | Our event |
|---|---|
| start time of the summary | `match_start` |
| the ten players of the summary | 10 `champion_pick`, at the start time: the draft is not in the data |
| `CHAMPION_KILL` | `kill` with `assists`; no list of helpers means 0 |
| `ITEM_PURCHASED` | `item_purchase` **without `gold`: the data has no price** |
| `GAME_END` and the length | `match_end` |
| 16 other kinds | counted and left out |

- **Players are seats,** 1 to 10. No player id and no name comes through.
- **A match has a code,** made from its id and a secret. Without the secret, trying all ids would
  undo the code.
- **An event's id is a fingerprint of its content,** plus "copy 1, 2, 3" for equal events. The order
  in the file does not matter. Slice R.0 (the mentor, 26 December): 5 matches fetched a second time
  with another key had the same events, the same order and the same number of copies. Only the
  players' ids differ, because they are encrypted per key; they are in no event.
- **A match that is not whole is refused as a whole** and counted. No error text holds a value from
  the files. The output goes through the privacy check of `real_match_data/` before it is printed.

## The run over the 50 local matches (26 December 2026)

| Count | |
|---|---|
| Matches translated / refused | 50 / 0 |
| Timeline events: used + left out = read | 14,478 + 44,062 = 58,540 |
| Messages (used + 50 starts + 500 picks) | 15,028, each with an id of its own |
| of them copies of an equal event | 193, all purchases |
| Dead letters because of "player 0" | 107: 7 kills and 100 purchases |
| Dead letters with rules versions 1 to 3 | 11,606: `gold` is required, and no purchase has it |
| **Dead letters with rules version 4** | **107**, the ones with "player 0" |

## Through the pipeline (27 December 2026)

Every number of the first four columns was written down before the run, but for one: of the 45, "0 to a few hundred" were expected to be late.

| Step | Bronze | Silver | Late | Dead letters | Verify |
|---|---|---|---|---|---|
| The 5 oldest matches | 1,539 | 1,528 | 0 | 11 | PASS |
| The other 45, the job killed with SIGKILL in the middle of a batch | 15,028 | 14,921 | 0 | 107 | PASS |
| All 50 a second time | 30,056 | 14,921 | 0 | 107 | PASS for both first runs, again |
| 10 matches that are older than all of those | 33,016 | 14,921 | 2,938 | 129 | PASS |

- **Sending everything twice added nothing** but the raw copies in bronze.
- **A backfill that comes too late is not lost:** all accepted events of the 10 older matches went to the late table, and gold reads it.
- **The warehouse has all 60 matches,** complete, and each accepted event once: compared with gold and with the manifests, 0 differences.
- **No player got a score or a flag,** and the gold spent is "not known" for all 600 seats, because the data has no price.
- **Nothing real came through:** the lake, the logs, the manifests and the whole database were searched for every match id, player id and name of both folders. Found: 0. The values planted for the test were all found.
- **What verify could not judge here:**
  - *Being on time (R4, R5):* it judges that only in a run without expected dead letters, and each of these has some.
  - *A good copy after a bad one (R15):* there was none.
  - *The second sending (R11):* every event has two raw copies then, and with two copies this rule does not judge. So that sending is judged by its counts, in the table above.

**Settled: rules version 4** keeps a purchase without a price, with the flag `price_unknown`. Its sums are
"not known" (DR.3). A price is never guessed.
