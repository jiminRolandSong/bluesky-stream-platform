# Remaining Phase 1 measurements: likes volume and rev in us-east vs us-west (2026-12-26)

[한국어](2026-12-26-phase1-volume-rev.md) · English

- Likes run at about 22.2 to 23.6 million a day, 14.5 to 15.4GB raw. They do not fit safely on the remaining disk (ADR-004).
- `rev` is mostly the same across regions, but **not always**. In 1 of 5 ten-minute windows, 1,068 posts from one account arrived with a different `rev` in us-east and us-west (ADR-008).
- The pipeline reads only us-east today, so it is not affected. Switching regions would store such posts twice.

The production server and DB were not used. The `meter/` scripts ran on GitHub Actions and only read and counted Jetstream.

## 1. Likes and posts volume

Jetstream can be rewound up to 36 hours. Each run covered about 34.5 hours with 70 samples 30 minutes apart, 2 minutes each. This was done twice.
That is 140 minutes read per run; the rest is estimated from the samples.

- Run A: 12-25 04:29 to 12-26 14:56 UTC
- Run B: 12-25 04:50 to 12-26 15:20 UTC

| Collection | Run | Mean per second (95% interval) | Median per second | Min to max per second | Events per day | Raw size per day | Mean event size |
|---|---|---|---|---|---|---|---|
| likes | A | 256.7 (±48) | 225.4 | 152.3 to 1,575.1 | 22.18 million | 14.45GB | 652B |
| likes | B | 272.9 (±53) | 224.8 | 157.6 to 1,798.8 | 23.58 million | 15.35GB | 651B |
| posts | A | 64.1 (±22) | 40.1 | 25.3 to 536.6 | 5.53 million | 6.44GB | 1,164B |
| posts | B | 45.2 (±9) | 37.2 | 23.4 to 328.8 | 3.91 million | 3.89GB | 995B |
| account events etc. | A | 26.2 | 26.1 | 25.7 to 27.2 | 2.26 million | 0.76GB | 335B |
| account events etc. | B | 26.1 | 26.1 | 25.4 to 26.7 | 2.25 million | 0.76GB | 335B |

- The 95% interval is approximate and assumes the samples are independent.
- The post means differ between runs because of short bursts. Samples above 100 per second: 7 of 70 in A, 3 of 70 in B.
- Sizes are the JSON as Jetstream sent it, not the size stored in the DB.

### Disk estimate

ADR-004 says to add likes if they fit the disk plan with raw likes kept for only 6 to 12 hours.
The DB size of one like was measured by inserting 300,000 synthetic rows into a table with only the needed columns: 376 bytes including the index.

| Item | Keep 6 hours | Keep 12 hours |
|---|---|---|
| Like rows | 5.55 to 5.90 million | 11.09 to 11.79 million |
| Both PostgreSQL instances | about 4.2 to 4.4GB | about 8.3 to 8.9GB |

- The data disk uses 48GB of 59GB and has 9.0GB free (12-26 14:53 UTC). Posts alone already exceeded the original 30GB plan.
- The estimate leaves out Kafka, WAL and per-post aggregates. Keeping likes in Kafka for 24 hours like posts would need about 14 to 15GB more.
- 12 hours would use nearly all of the 9.0GB left. 6 hours fits on paper, but the disk can already fill up if partition cleanup fails for a single day, so it is not safe.

## 2. rev in us-east vs us-west

The same 10-minute windows were rewound and read from each region, then checked for whether each `(uri, operation, rev)` was in both.

| Window start (UTC) | Same rev in both | Different cid | Different rev | us-west only |
|---|---|---|---|---|
| 12-25 18:55 | 40,413 | 0 | 0 | 6 |
| 12-26 03:00 | 25,693 | 0 | 0 | 8 |
| 12-26 13:20 | 21,783 | 0 | 0 | 439 |
| 12-26 15:07 | 89,774 | 0 | 0 | 0 |
| 12-26 15:36 | 78,092 | 0 | **1,068** | 0 |

Apart from the 1,068 with a different rev, no event was in us-east only. The first and last minute are left out of the "only" counts.

### The 1,068 with a different rev

- All are posts from a single account. The `cid` was the same; only the `rev` differed.
- The 5 examples checked all carried one shared `rev` in us-east and one other shared `rev` in us-west.
- The cause is not confirmed. The official docs do not explain it.
- Impact: no duplicates today, because the cursor and region are fixed to us-east. After a switch to us-west, the idempotency key `(uri, rev)` would not stop these rows.

### Events in us-west only

- For the 6 and the 8, the post or its account was deleted later in every case.
- For the 439, only 100 accounts were checked. Their 113 events match the 75 deletes and 38 updates that came later.
- So us-east appears to leave out old events for posts that have since been deleted or updated when it replays. The two windows less than about an hour old had 0.
- Impact: after a long outage, a rewind can deliver a `delete` with no `create`. The 9 reclaims on 12-23 to 12-26 lasted about 29 minutes in total, shorter than that.

## Failed run

The first volume run stopped on a connection timeout after 53 of 70 samples. Retries were added and the measurement was redone from the start. Samples from the first run are not mixed into the table above.

The rev comparison first read both regions live. In the first run (15:07) all 89,787 events matched; in the second (15:36) 1,068 of 79,136 differed. The first run alone would have led to the wrong conclusion that `rev` is always the same.

## Limits

- 34.5 hours says nothing about differences between weekdays. 12-25 and 12-26 are holidays and may not be typical.
- Short bursts between the 2-minute samples can be missed.
- A rewind leaves out old events of posts already deleted, so the counts may be slightly low.
- The rev comparison covers posts only, 50 minutes in total.

Raw output: [2026-12-26-phase1-volume-rev-raw/](2026-12-26-phase1-volume-rev-raw/). To measure again: `python -m meter.sample_volume`, `python -m meter.rev_compare <start time>`. Run A used an earlier version that differs only in how it finds the rewind position.
