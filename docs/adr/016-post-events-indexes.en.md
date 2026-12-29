# ADR-016: Indexes on `post_events` = primary key only, no extra indexes

[한국어](016-post-events-indexes.md) · English

- Status: Accepted (2026-12-29, decided by Jimin in chat; confirmed by merging this PR)

## Decision
- `post_events` gets no index beyond the primary key `(uri, rev, rev_time)`. The `inserted_at` indexes on `post_events_early` and `DEFAULT` stay, for retention deletes (ADR-009).
- Time-range queries rely on pruning of hourly partitions (ADR-009).
- To look up an account, use `uri >= 'at://<did>/' AND uri < 'at://<did>0'` instead of `did = ...`. `uri` starts with the account, so this uses the primary key.

## Options considered
Measured in the work environment with 1.2 million synthetic posts. Insert cost is the increase in time and WAL for inserting 100,000 rows ([full results](../results/2026-12-29-phase4-index.en.md)).

| Option | Query it speeds up | Insert cost | Verdict |
|---|---|---|---|
| Primary key only | Account lookup 0.3ms (`uri` range) | Baseline | Chosen |
| GIN `(hashtags)` | Posts with one hashtag 151 → 0.3ms | Time +20%, WAL +17% | Nothing uses this query today |
| B-tree `(did, rev_time)` | `did =` lookup 140 → 0.2ms | Time +41%, WAL +15% | The primary key already makes the same lookup fast |
| B-tree `(rev_time)` | 5-minute post count 8 → 0.8ms | Time +18%, WAL +6% | Counts per minute are in the rollup table |
| BRIN `(rev_time)` | None | Almost none | The planner did not use it |

## Rationale
1. This table is mostly written to. An index adds cost to every insert, and its WAL also goes to the replica and the S3 backup.
2. Aggregates over the last hour read every row of that hour, so no index made them faster. Reading a single partition is enough (about 42ms).
3. An index can be added when it is needed. Raw data is kept for 3 days, so creating it on new partitions covers everything after 3 days.

## Costs
- Finding posts by one hashtag reads all 3 days. In production that includes reading from disk, so it is much slower than the measured 151ms.
- The `uri` range condition is only correct with collation `C` (the CloudNativePG default). It can't be used if the collation changes.

## Conditions for revisiting
- A feature that really uses hashtag search appears (GIN)
- Queries on conditions other than time range or account become common
