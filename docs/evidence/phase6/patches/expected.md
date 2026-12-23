# 6.5: expected rows, written 2026-12-23T16:58:27+00:00

T (14.4 is out) = 2026-12-23T17:00:00+00:00. A row is late if its time is not after the watermark: the newest time of all EARLIER batches - 60 s.
The late counts hold if the run arrives in one batch. If it is split, the second batch has its own watermark, and the count is worked out from the recorded one.

| Run | Seed | Match | Patch | Start | End | Events | Late | Winner | Picks whose champion changed in 14.4 | ...of them, a join by time would be wrong |
|---|---|---|---|---|---|---|---|---|---|---|
| A | 1798045108497 | 3f9e3684 | 14.2 | 10-20 18:00:01 | 18:01:42 | 19 | 19 | red | 3 | 0 |
| A | 1798045108497 | b48c07b9 | 14.2 | 10-20 18:00:06 | 18:02:11 | 19 | 19 | red | 4 | 0 |
| B | 1798045109494 | df7addd8 | 14.3 | 12-23 16:59:49 | 17:02:07 | 21 | 0 | red | 5 | 3 |
| B | 1798045109494 | 8c5a2521 | 14.3 | 12-23 16:59:57 | 17:01:26 | 21 | 0 | blue | 3 | 3 |
| C | 1798045110498 | 3439dcfd | 14.4 | 12-23 17:00:02 | 17:02:08 | 17 | 14 | red | 4 | 0 |
| C | 1798045110498 | 35b8d8a5 | 14.4 | 12-23 17:00:09 | 17:01:44 | 18 | 14 | blue | 3 | 0 |
| D | 1798045111494 | 9362736f | 14.3 | 12-23 17:01:04 | 17:03:22 | 18 | 2 | red | 4 | 4 |
| D | 1798045111494 | d2fe8569 | 14.3 | 12-23 17:01:06 | 17:02:34 | 21 | 1 | blue | 4 | 4 |

**After the four runs:** every match complete; matches outside their patch's dates: the 2 of run D and no other; no unknown champion or patch.

The rows in full, with every pick's champion version: `expected.json`.
