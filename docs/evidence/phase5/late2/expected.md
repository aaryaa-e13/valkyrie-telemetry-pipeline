# make optimize, then make smoke-late once more: what I expect. Written 26 December, before the run (approved: "about 250 messages")

**The question:** do the slow silver batches come from the many small files, or from Phase 5's code?

**What the past says (read only, from Delta's log and the control table, 26 December 05:45 UTC):**
| Code | Live files in silver | Middle batch |
|---|---|---|
| old (before 25 Dec 21:12) | 225 to 299 | 12.7 s |
| old | 450 to 524 | 12.5 s |
| old | 675 to 749 | 13.0 s |
| **new (Phase 5)** | 675 to 749 | **20.0 s** |

So my first guess ("the many small files") looks wrong: with the old code three times as many files cost nothing. Not a clean proof: most of the old batches are from one two-hour run (a warm job, about 3 events each), the new ones from short tests with more events.

**Before (last night, `smoke-late`, commit 29f8166):** 17 silver batches, middle 18,977 ms, slowest 22,673 ms; parts: late 4,588 ms, watermark 2,274 ms; longest wait 61,664 ms. Live files then: silver 725, control 736, late 309, bronze 2,639.

## Steps and numbers
| Step | I expect |
|---|---|
| Free on C: | at least 14 GB, or the run does not start |
| `make optimize BACKUP=pre-optimize-p5` | exit 0; a checked backup first; silver 748 live files -> 21 (one per day), control 759 -> 1; the same 25,703 and 1,047 rows; no old file goes from the disk |
| Start of the job | resumes at the next batch number, rebuilds nothing, rules version 3 |
| `make smoke-late` | about 250 messages, every id once, verify without a FAIL |
| **Middle batch after** | **16 to 19 s: only 1 to 3 s less.** The watermark part becomes faster (it reads the control table), the merge a little |
| The verdict | more likely "not checkable" again than PASS. No third try |

**How I judge, fixed now:** the past shows about 12 s with few files. Middle batch after of 14 s or less: the files were the reason. 17 s or more: the new code is. Between: both, and I say how much.

**Alerts I name:** `ManyLateEvents` (the test sends late events on purpose). Any other one stops the run. `DiskLow` too.

## Corrections
- 06:11 UTC, before the start: the control table has **1,040** rows; 1,047 was the number of its versions. Free on C: 24.5 GB (the owner made room; it was 12.0 to 13.0 before).
- 06:11 UTC: `make optimize` refused after 3 s, before it touched anything: since Phase 6 the Makefile passes the live lake as if it were a copy (WHAT_BROKE). The owner said yes to the repair, and to `make optimize LAKE= BACKUP=pre-optimize-p5` in `~/valkyrie`, which stays on 29f8166.
- 06:45 UTC: `optimize` itself was done after about 3 minutes, backup included: silver 748 -> 22 live files (I had said 21: the lake has 22 days), control 759 -> 1. **What I had not on my sheet:** the wrapper then opens every file again for each of 2,046 old versions, 640,000 file reads, 2 to 5 hours at the measured speed. In Phase 3 it was 54 minutes for 556 versions.
- 06:47 UTC: the same question answered with every file opened once (`versions_once.py`, 20 s): all versions complete, rows before and after equal value by value.
- The owner: let it finish, **at most until 17:30 IST (12:00 UTC).** Then I stop it, `make replay-unlock` and `make gold-unlock` are approved for that case only, `smoke-late` runs, and the report says that my check took its place.
- 07:33 UTC: **`make optimize` ended with an error after 63 minutes.** The project's own command allows this check one hour (`docker_ops.run_maintenance_job`, 3,600 s). Nothing is wrong with the tables: `versions_once.py`, run again at 07:34, says the same. What is left: two locks of a process that has ended, the alert `StaleLease` (right, and not on my sheet), and the check itself, which goes on in its container. I record its output and touch nothing. The approval for the two unlocks was for the limit of 17:30 only, so I ask.
- 07:40 UTC, the owner: when the check in the container ends without a difference, release both locks, then `smoke-late` once. **Alert named from now on:** `StaleLease`, from the end of the command until the unlock.
- 10:34 UTC: the check in the container ended by itself: 2,046 versions, 0 with a difference, status ok (4 h). Right after it both locks were released, as approved (`late2/unlock.txt`). Next: `smoke-late`, once, alone.
- 10:48 UTC, **`smoke-late`: PASS.** 246 messages, every id once, verify PASS, longest wait 57,052 ms. 21 batches, middle **13,938 ms**, slowest 22,055; late 3,831, watermark 1,404. Alerts: `ManyLateEvents` and `StaleLease`, both named. **My forecast (16 to 19 s) was wrong.** By my rule the files were the reason, by 62 ms.
- 10:52 UTC, a check of that (`late2/parts.txt`): today fewer batches had late events, which lowers the middle. Like with like: with late events 19.7 -> 14.0 s, without 19.7 -> 15.7 s. So 4 to 6 s are real. The parts that the job measures itself (merge, late, watermark) explain only about 2 to 3 s of it.
- **What else changed between the two runs:** the PC was restarted in the morning. One run each. So "the files" is likely, not proven.
