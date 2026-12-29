# Comparing index candidates on likely queries (2026-12-29)

[한국어](2026-12-29-phase4-index.md)

**Result: the current partitions and primary key were enough for 4 of 5 representative queries. Only finding posts by a single hashtag needs an extra index.**

These numbers come from Docker in the work environment, not the production server. Most of the data was in memory, so in production, where it must be read from disk, queries that read everything are much slower.

## Method
- PostgreSQL 19.0, 1GB memory, `shared_buffers` 128MB, collation `C` (the CloudNativePG default).
- 1.2 million synthetic posts covering 12 hours in 12 hourly partitions. Table 838MB, primary key 185MB. Accounts and hashtags are skewed towards a few.
- One index was added at a time. Query times are the median of 5 (planning included). Insert cost is the median of 3 loads of 100,000 rows, committed every 500 rows.
- Scripts and full results: [raw folder](2026-12-29-phase4-index-raw/)

## Query time (ms)

| Query | None added | B-tree (rev_time) | BRIN (rev_time) | B-tree (did, rev_time) | GIN (hashtags) |
|---|---|---|---|---|---|
| Top hashtags in one hour | 42 | 42 | 45 | 43 | 43 |
| Posts per language in one hour | 42 | 41 | 43 | 42 | 42 |
| Post count in 5 minutes | 8.1 | **0.8** | 8.7 | 3.9 | 8.4 |
| An account's latest posts (`did =`) | 140 | 134 | 132 | **0.2** | 135 |
| An account's latest posts (`uri` range) | **0.3** | 0.3 | 0.4 | 0.4 | 0.4 |
| Posts with one hashtag | 151 | 147 | 150 | 168 | **0.3** |

## Insert cost

| | None added | B-tree (rev_time) | BRIN (rev_time) | B-tree (did, rev_time) | GIN (hashtags) |
|---|---|---|---|---|---|
| Index size | 0 | 25.9MB | 0.3MB | 77.8MB | 11.5MB |
| Inserting 100,000 rows | 0.56s | 0.66s | 0.58s | 0.79s | 0.67s |
| WAL while inserting | 94MB | 100MB | 94MB | 108MB | 110MB |

## Reading the results
- **Partition pruning does the job of an index.** The plan for a one-hour query lists only that hour's partition. It counts every row in there, so an extra index doesn't help.
- **The primary key also serves account lookups.** `uri` starts with `at://<did>/...`, so `uri >= 'at://<did>/' AND uri < 'at://<did>0'` (`0` is the character after `/`) uses the primary key. This is only correct with collation `C`.
- **BRIN was not used.** The primary key contains `rev_time`, so for the 5-minute query the planner read the primary key, which is smaller than the table.
- Counts per minute are already in the rollup table (`post_counts_minute`), so the 5-minute query is no reason to keep a B-tree.
