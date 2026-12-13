# ADR-009: Partitioning = RANGE on `rev_time`, daily (draft), 3-day raw retention, managed by a hand-written SQL function

[한국어](009-partitioning-retention.md) · English

- Status: Proposed (Phase 0 draft; partition size and retention settled in Phase 4)

## Decision
- Split `post_events` into **RANGE partitions** on `rev_time`. Draft size is **one day**.
- Create future partitions **3 days ahead**. Out-of-range values go to a `DEFAULT` partition, and any row there triggers an alert (an anomaly signal such as a PDS with a skewed clock).
- **3-day retention:** partitions older than 3 days are `DETACH PARTITION ... CONCURRENTLY`'d and then `DROP`ped. No `DELETE`. Rollup tables are kept forever.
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

## Conditions for revisiting
- One daily partition exceeds 2GB, or the main queries read ranges much shorter than a day (go hourly)
