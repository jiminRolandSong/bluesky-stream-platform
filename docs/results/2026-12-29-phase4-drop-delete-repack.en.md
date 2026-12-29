# DROP vs DELETE, and trying REPACK (2026-12-29)

[한국어](2026-12-29-phase4-drop-delete-repack.md)

**Result: removing the oldest day (200,000 rows) with `DROP` wrote 2.5MB of WAL and returned the disk space at once. `DELETE` + `VACUUM` wrote 367–418MB of WAL and, without partitions, returned no disk space.** The design of dropping whole partitions (ADR-009) stays.

These numbers come from Docker in the work environment, not the production server. Times will differ there, but the differences in WAL and size come from the method.

## Method
- PostgreSQL 19.0, 1GB memory, `shared_buffers` 128MB, `wal_level=logical`, autovacuum off (so it can't run during a measurement).
- 800,000 synthetic posts covering 4 days, about 820MB with indexes. The oldest day is removed.
- Every run starts from a file copy of the same database, and only the removal method changes. 3 runs each, all kept. One trial run before them is left out because it failed to measure the size of the table without partitions (its WAL was nearly the same).
- Scripts and full results: [raw folder](2026-12-29-phase4-drop-delete-repack-raw/)

## DROP vs DELETE

| Table | Method | Time | WAL | Size (before → after) |
|---|---|---|---|---|
| Hourly partitions | `DROP` (24 of them) | 0.17–0.20s | 2.5MB | 823 → 617MB |
| Hourly partitions | `DELETE` + `VACUUM` | 0.98–1.15s | 367MB | 823 → 649MB |
| No partitions | `DELETE` + `VACUUM` | 1.37–1.42s | 418MB | 819 → 819MB |

- WAL is what gets sent to the replica and uploaded to S3, so it affects disk, network and backup size.
- WAL was measured right after a checkpoint, when each page's first change is logged in full. That is a bad case for `DELETE`.
- Without partitions, the size stays the same even after `VACUUM`. New rows reuse the free space, but it does not go back to the disk.
- After `DELETE` on hourly partitions, the table files are empty but 32MB of indexes remain.

## REPACK
After `DELETE` + `VACUUM` of one day on the table without partitions, REPACK reclaimed the free space. Meanwhile one row was inserted every 10ms and its wait was measured.

| Command | Time | Longest INSERT wait | Size (before → after) | Temporary extra space | WAL |
|---|---|---|---|---|---|
| `REPACK` | 3.4–3.6s | **3.2–3.4s** | 819 → 592MB | 592MB | 542MB |
| `REPACK (CONCURRENTLY)` | 3.5–3.7s | **0.05–0.07s** | 819 → 592MB | 592MB | 556MB |

- `CONCURRENTLY` takes about as long, and writers hardly wait. Every row inserted while it ran was still there.
- It builds a new table next to the old one, so **it needs free disk for the data being kept, not for the space being reclaimed.** WAL comes on top. It can't be used when the disk is almost full.
- `CONCURRENTLY` does not work on a partitioned parent table and has to be run on each partition. A table owner who is not a superuser could run it.

## What this means here
- Dated partitions keep using `DROP`.
- The partition for rows read as 1970 (`post_events_early`) and `DEFAULT` contain recent rows too, so they use `DELETE`. New rows reuse the space freed every hour, so `REPACK` is not scheduled. A person runs it only after a large one-off delete leaves a lot of free space.
