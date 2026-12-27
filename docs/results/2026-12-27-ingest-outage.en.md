# Ingestion outage and recovery (2026-12-26 to 12-27)

[한국어](2026-12-27-ingest-outage.md)

**Result: no permanent loss. However, ingestion was down for about 9 hours 38 minutes, and during recovery 101,770 events were deleted from Kafka before they were stored.** The deleted events were fetched again from Jetstream and all of them were filled in.

- This was a real production incident, not a planned fault injection.
- There was no alert, so nothing detected it automatically. It was found by chance during a scheduled check of the partition drop on the morning of 12-27.

## Timeline (UTC)

| Time | Event |
|---|---|
| 12-26 16:09 | The producer exits with `MSG_SIZE_TOO_LARGE` and keeps restarting on the same event. Ingestion stops |
| 12-27 01:47 | PR #37 deployed (10MiB message limit). Ingestion resumes |
| 12-27 01:59 | The consumer records 65,571 deleted events on partition 1 in `ingest_gaps` |
| 12-27 02:14 | 36,199 recorded on partition 0 |
| 12-27 02:32 | PR #38 deployed (receive limit of 500 per second) |
| 12-27 03:18 | Cursor moved back to 30050510636 and the replay starts |
| 12-27 03:32 | PR #39 deployed (a connection that moved the cursor forward resets the reconnect wait to 1 second) |
| 12-27 04:46 | Data disk grown from 60GB to 70GB (PR #41) |
| 12-27 06:18 | Confirmed that all 101,770 deleted events are stored |
| 12-27 07:00 | Caught up with new posts. The age of the last stored event drops below 1 second |

## Causes

1. **Outage:** one message, once wrapped in its envelope, exceeded Kafka's default limit (1MB). `produce()` raised an exception, and because the cursor stayed before that event, every restart died at the same place. The actual size of that event was not measured.
2. **Deletion before storage:** the producer received the backlog at about 7,900 events per second while the consumer stored about 800. The difference exceeded the Kafka retention cap (1GB per partition), so segments that had not been read yet were deleted.
3. **Misjudgement:** after PR #37 was deployed, the remaining headroom was miscalculated twice. Pausing ingestion was proposed at 01:58, but by the time the answer came at 02:15 both deletions had already happened.

## Result of the replay

Rows newly stored after 03:18:50 in the replayed range (seq 30050510636 to 30075739884):

| Target | New rows |
|---|---|
| `post_events` 12-26 partition | 67,901 (create 65,181, delete 2,326, update 394) |
| `post_events` `DEFAULT` partition | 611 (create 477, delete 116, update 18) |
| `account_events` | 33,258 (identity 32,071, account 1,187) |
| **Total** | **101,770** |

- This equals the 65,571 + 36,199 = 101,770 events recorded in `ingest_gaps`.
- The 12-26 partition grew from 4,110,764 to 4,178,665 rows (+67,901). The per-minute rollup grew by the same total: +6,522 at 17h, +38,933 at 18h and +22,446 at 20h. Replayed duplicates did not inflate the rollup.
- Every hour from 12-26 16h to 12-27 02h has all 60 minutes.
- Checked again at 07:21, after catching up: all 441 minutes from 12-27 00:00 to 07:20 have data.
- `ingest_gaps` still has 5 rows. The records are not removed.

## Problems during the replay

1. **Connections dropped often**, many of them after 11–20 seconds. The reconnect wait grew to 31 seconds, and for a while the replay was slower than real time (about 310 seq per second against about 570). Since PR #39 it reconnects in about 1 second. The cause of the drops is unconfirmed. The guess is that the server drops us because we read slowly, at 500 events per second.
2. **The disk nearly ran short.** At 04:34 there was 10.0GB free, estimated to shrink to 0.8–2.2GB just before the next partition drop. After growing to 70GB, 20.3GB is free.
3. **New posts were stored late.** New posts waited their turn during the replay. At 06:17 the pipeline was about 1 hour 17 minutes behind, and it caught up at 07:00. From then until 07:21 the delay was mostly under 2 seconds, but it rose once to 89 seconds at 07:12 and recovered within a minute. A short burst of events hit the 500-per-second limit; it happened again at 07:28 and 07:31. It was first attributed to a dropped connection (corrected).

## What changed and what remains

| Problem | Action |
|---|---|
| Exits on a large message | Limit raised to 10MiB in the clients and both topics (PR #37, ADR-006) |
| Backlog overflows Kafka | Receiving capped at 500 per second (PR #38, ADR-007) |
| Wait grows even while data arrives | Wait resets to 1 second when the cursor moves forward (PR #39, ADR-003) |
| Low disk headroom | Grown to 70GB (PR #41, ADR-010) |
| Nobody noticed for over 9 hours | **Open.** The Phase 3 alerts are needed |
| Cause of the dropped connections | **Open.** Unconfirmed |

## What this result does not prove

- The counts match. The deleted events were not compared one by one; Phase 6 does that comparison.
- Rows newly added to the 12-24 and 12-25 partitions could not be counted because the query timed out. The total above already reaches 101,770.
- Recovery was possible because it happened within 36 hours. The lookback limit for the start of the outage was 12-28 04:09 UTC.
