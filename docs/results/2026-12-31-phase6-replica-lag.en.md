# Failover that loses commits, and where the offset is stored, CI (2026-12-31)

[한국어](2026-12-31-phase6-replica-lag.md)

**Result: even when a failover erased committed data, the current consumer lost 0 events in all 12 runs.** A consumer made wrong on purpose, which reads its position from the Kafka offset, lost events in all 12 runs of the same fault (672–63,909 per run).

This experiment shows why the position is stored in the DB in the same transaction as the data ([ADR-007](../adr/007-positions-commit-order.en.md)). It was measured on kind clusters in GitHub Actions, not on the production server, and the wrong consumer is never deployed.

## What happens

The replica copies the primary asynchronously. If the primary suddenly disappears, commits that the replica has not received disappear with it.

1. Block traffic between the primary and the replica for 20 seconds. The primary keeps committing and the replica falls behind.
2. Force-delete the primary pod. The replica that fell behind becomes the new primary, without the last 20 seconds of commits.
3. The consumer reconnects and decides where to read from. This is where the two differ.

| | Reads its position from | Restarts at |
|---|---|---|
| Current consumer | The DB. It is in the same transaction as the data, so it went back 20 seconds together with the data | The first event that disappeared |
| Wrong consumer | Kafka. It has moved on regardless of the failover | After the events that disappeared, skipping them |

## 10 repetitions

| Consumer | Events compared | Messages the replica had not received | Lost | Wrong rollup minutes | New `ingest_gaps` | Longest gap between store times: median (min–max) |
|---|---|---|---|---|---|---|
| Current code | 95,672 | 27,014 | **0** | 0 | 0 | 24.3 s (24.1–26.2) |
| Wrong code | 94,927 | 75,967 | **76,004** | 0 | 30 | 24.1 s (24.1–39.9) |

- Counts are totals over the 10 runs. "Messages not received" is the offset difference between the two DBs just before the primary was deleted. More can be committed between that measurement and the deletion, so read it as "at least".
- **In 9 of 10 runs, the wrong code lost exactly the number of messages the replica had not received.** The other run lost 37 more (63,872 and 63,909), probably committed between the measurement and the deletion.
- The longest gap includes the 20 seconds of blocked replication, because the rows stored in that time disappear. From event to (repeated) storage took at most 27.3 s with the current code. That is within the 30-second freshness target (ADR-015), but with little margin. Losing the primary while replication is further behind would exceed it.
- The 39.9 s is run 9 of the wrong code. Events surged in that window and the new primary came up late (DB connections were refused for about 17 seconds).
- Posts missed by the recorder, recorder reconnects, events sent to the DLQ and events that entered Kafka twice were 0 for both.
- PR checks ran each one twice more. The current code lost 0 and 0, and the wrong code lost 685 and 808 (equal to the messages not received).
- Output: [raw folder](2026-12-31-phase6-replica-lag-raw/). Run: [10 repetitions](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/52929947204)

## What we learned

- **The comparison tool really detects loss.** Every earlier experiment showed 0 lost events, so it was impossible to tell whether nothing was lost or the tool could not see it.
- **Even with the wrong consumer, the loss was not hidden.** Every run left one `ingest_gaps` row for each of the 3 partitions, because the consumer records it when it starts after the position the DB remembers. Without a position in the DB, this check would not be possible either.
- 0 wrong rollup minutes does not mean nothing was lost. The rollup is compared with the stored rows, so it still matches when whole rows are missing.

## What this does not prove

- Reading again requires the events to still be in Kafka. Replication that is behind for longer than the Kafka retention (24 hours) is not covered.
- Losing Kafka and the DB together, when the whole node disappears, is not covered either. That belongs to the Phase 5 rehearsal of restoring from the S3 backup.
- Ten successes do not mean the chance of loss is zero (ADR-017).
