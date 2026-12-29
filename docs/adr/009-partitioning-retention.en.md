# ADR-009: Partitioning = RANGE on `rev_time`, hourly, 3-day raw retention, managed by a hand-written SQL function

[한국어](009-partitioning-retention.md) · English

- Status: Accepted (2026-12-13, PR #2)

## Decision
- Split `post_events` into **RANGE partitions** on `rev_time`. The size is **one hour** (changed from one day on 2026-12-29).
- Create future partitions **24 hours ahead**. Values before 2020 (PDSes that do not build `rev` from a clock) go to their own partition, `post_events_early`, and other out-of-range values go to the `DEFAULT` partition.
- **3-day retention:** `DROP` a partition 3 days after its range ends. Only `post_events_early` and `DEFAULT`, whose `rev_time` can't be trusted, use `DELETE`, 3 days after the row was stored. Rollup tables are kept forever.
- Partition creation and removal is **one hand-written SQL function** (`maintain_partitions()`), called hourly by a K8s CronJob.

## Options considered
| Option | Pros | Why rejected |
|---|---|---|
| No partitioning | Simplest | Retention becomes `DELETE`, growing bloat and WAL. The design this project should show disappears |
| Hourly | Finer pruning, smaller drop unit | Chosen (2026-12-29). It means 72 partitions plus 24 future ones, so it was first postponed as too many if daily volume was small |
| Daily | About 6 partitions for 3-day retention, easy to explain | Nearly 4 days pile up just before each drop, so the disk peak is high. Chosen first, then changed |
| pg_partman | Proven tool | May be missing from the default CNPG image, and has more to explain than a hand-written function. Kept as a Phase 4 comparison |

## Rationale
1. `DROP` only changes metadata, so bloat and WAL are near zero. Removing one day of 200,000 rows wrote 2.5MB of WAL with `DROP` and 367–418MB with `DELETE` + `VACUUM` ([comparison](../results/2026-12-29-phase4-drop-delete-repack.en.md)).
2. `rev_time` is issued by the server, so out-of-range values are rarer than with the client-supplied `createdAt`.
3. 3-day retention and a 30GB disk match the daily volume estimate (2–4GB for primary + replica together).

## Costs
- Queries without a time condition check all of the roughly 100 partitions. In a local test, planning time on a new connection grew from about 1ms to 8ms.
- Actual retention drops from 3–4 days to between 3 days and 3 days 1 hour.

## Corrections
- 2026-12-23: removal changed from `DETACH ... CONCURRENTLY` + `DROP` to plain `DROP`. PostgreSQL 19 refuses `DETACH ... CONCURRENTLY` on a table that has a `DEFAULT` partition (`cannot detach partitions concurrently when a default partition exists`). `DROP` briefly locks the parent table, so it runs with a 5-second `lock_timeout` and retries the next hour if it can't get the lock.
- 2026-12-23: automatic partition maintenance moved from Phase 4 to Phase 2. At the measured row size (about 1.1KB) and 34–60 events per second, a day takes about 6.5–11GB (primary + replica), so rationale 3's estimate (2–4GB) and a 30GB disk cannot hold 3 days. Retention stays at 3 days and the data disk grows to 60GB (ADR-010).
- 2026-12-25: the `DEFAULT` partition alone is an exception and uses `DELETE`. Some PDSes build `rev` from a counter instead of a clock, so their events always get a `rev_time` of 1970-01-01. About 340,000 of them landed in `DEFAULT` on 12-24 (about 620,000 in total, from 9,161 accounts), and with no retention there the disk keeps filling. Since `rev_time` can't be trusted, the same 3 days are counted from the time we stored the row (`inserted_at`). Daily partitions still use `DROP`. "Any row in `DEFAULT` triggers an alert" would now always fire, so Phase 3 sets a new condition.
- 2026-12-25: when one run both created and dropped partitions, it deadlocked with the consumer and the maintenance job failed 3 times in a row (00:07 UTC, succeeded the next hour). It now locks the parent table before creating or dropping, so it takes locks in the same order as the consumer (parent, then partition).
- 2026-12-29: the size is settled at **one hour** instead of one day. Dropping a whole day at once lets the disk reach 86.5% just before the drop, close to the alert threshold (88%). With hourly partitions the peak is estimated at about 75% (about 71% right after the 12-29 drop, plus one hour of data and normal variation). Existing daily partitions are left alone, so the full effect comes after the last daily partition is dropped.

  Local comparison (PostgreSQL 19.0, 512MB memory, 900,000 synthetic rows covering 3 days, 2 runs each; not production values):

  | Size | INSERT of 900,000 rows | One-hour range query | Planning time on a new connection for a `uri`-only query |
  |---|---|---|---|
  | Day | 12.8–14.0s | about 25ms | about 1ms |
  | 6 hours | 10.3–11.1s | about 10ms | about 2ms |
  | 1 hour | 8.7–8.8s | about 3ms | about 8ms |

- 2026-12-29: rows read as 1970 moved from `DEFAULT` to their own partition, `post_events_early`. When a partition is attached, PostgreSQL reads all of `DEFAULT` to check for overlapping rows, and INSERTs stop meanwhile. Locally, with 700,000 rows (547MB) in `DEFAULT`, creating one daily partition took 7.3 seconds. After the move, a whole maintenance run (including creating hourly partitions) took 0.02 seconds.

## Conditions for revisiting
- Queries without a time condition become common enough for planning time to matter
- The `DEFAULT` partition grows again and INSERTs visibly stop every hour
