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

**Slice R.2, sending them: ready and tested with invented matches, not run yet** (DR.4).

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

**Settled: rules version 4** keeps a purchase without a price, with the flag `price_unknown`. Its sums are
"not known" (DR.3). A price is never guessed.
