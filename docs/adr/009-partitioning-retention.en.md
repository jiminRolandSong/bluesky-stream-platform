# ADR-009: Partitioning = RANGE on `rev_time`, daily (draft), 3-day raw retention, managed by a hand-written SQL function

[한국어](009-partitioning-retention.md) · English

- Status: Accepted (2026-12-13, PR #2)

## Decision
- Split `post_events` into **RANGE partitions** on `rev_time`. Draft size is **one day**.
- Create future partitions **3 days ahead**. Out-of-range values go to a `DEFAULT` partition, and any row there triggers an alert (an anomaly signal such as a PDS with a skewed clock).
- **3-day retention:** keep today (UTC) and the 3 days before it, and `DROP` older partitions. No `DELETE`. Rollup tables are kept forever.
- Partition creation and removal is **one hand-written SQL function** (`maintain_partitions()`), called hourly by a K8s CronJob.

## Options considered
| Option | Pros | Why rejected |
|---|---|---|
| No partitioning | Simplest | Retention becomes `DELETE`, growing bloat and WAL. The design this project should show disappears |
| Hourly | Finer pruning, smaller drop unit | 72 partitions for 3 days plus future ones. Too many if daily volume is small (revisit after measuring) |
| Daily | About 6 partitions for 3-day retention, easy to explain | Chosen (draft) |
| pg_partman | Proven tool | May be missing from the default CNPG image, and has more to explain than a hand-written function. Kept as a Phase 4 comparison |

## Rationale
1. `DROP` only changes metadata, so bloat and WAL are near zero. Phase 4 compares it with `DELETE` in numbers (changing one thing at a time, as in GH Archive).
2. `rev_time` is issued by the server, so out-of-range values are rarer than with the client-supplied `createdAt`.
3. 3-day retention and a 30GB disk match the daily volume estimate (2–4GB for primary + replica together).

## Costs
- Volume is an estimate, so size and retention may change. Phase 1 measures it; Phase 4 accepts or supersedes this ADR.

## Corrections
- 2026-12-23: removal changed from `DETACH ... CONCURRENTLY` + `DROP` to plain `DROP`. PostgreSQL 19 refuses `DETACH ... CONCURRENTLY` on a table that has a `DEFAULT` partition (`cannot detach partitions concurrently when a default partition exists`). `DROP` briefly locks the parent table, so it runs with a 5-second `lock_timeout` and retries the next hour if it can't get the lock.
- 2026-12-23: automatic partition maintenance moved from Phase 4 to Phase 2. At the measured row size (about 1.1KB) and 34–60 events per second, a day takes about 6.5–11GB (primary + replica), so rationale 3's estimate (2–4GB) and a 30GB disk cannot hold 3 days. Retention stays at 3 days and the data disk grows to 60GB (ADR-010).
- 2026-12-25: the `DEFAULT` partition alone is an exception and uses `DELETE`. Some PDSes build `rev` from a counter instead of a clock, so their events always get a `rev_time` of 1970-01-01. About 340,000 of them landed in `DEFAULT` on 12-24 (about 620,000 in total, from 9,161 accounts), and with no retention there the disk keeps filling. Since `rev_time` can't be trusted, the same 3 days are counted from the time we stored the row (`inserted_at`). Daily partitions still use `DROP`. "Any row in `DEFAULT` triggers an alert" would now always fire, so Phase 3 sets a new condition.
- 2026-12-25: when one run both created and dropped partitions, it deadlocked with the consumer and the maintenance job failed 3 times in a row (00:07 UTC, succeeded the next hour). It now locks the parent table before creating or dropping, so it takes locks in the same order as the consumer (parent, then partition).

## Conditions for revisiting
- One daily partition exceeds 2GB, or the main queries read ranges much shorter than a day (go hourly)
