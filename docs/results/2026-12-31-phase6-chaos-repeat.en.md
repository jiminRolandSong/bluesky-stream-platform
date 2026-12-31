# Fault injection repeated 10 times, CI (2026-12-31)

[한국어](2026-12-31-phase6-chaos-repeat.md)

**Result: five faults, 10 runs each, 50 runs in total, with 0 lost events and 0 wrong rollup minutes.** The time that storing stops after a consumer kill or the loss of the DB primary is now always within the freshness target (30 seconds, ADR-015).

This was measured on kind clusters in GitHub Actions, not on the production server. The method and pass criteria are in the [first-run record](2026-12-30-phase6-chaos-kind.en.md) and [ADR-017](../adr/017-chaos-verification.en.md).

## 10 repetitions

| Fault | Passed | Events compared | Lost | Wrong rollup minutes | Events that entered Kafka twice | Storing stopped for: median (min–max) |
|---|---|---|---|---|---|---|
| producer `kill -9` | 10 / 10 | 47,259 | 0 | 0 | 433 | 2.0 s (1.1–2.0) |
| consumer `kill -9` | 10 / 10 | 50,437 | 0 | 0 | 0 | 10.6 s (10.0–10.8) |
| Kafka pod force-deleted | 10 / 10 | 48,600 | 0 | 0 | 0 | 7.0 s (6.0–7.1) |
| Jetstream connection blocked for 5 minutes | 10 / 10 | 688,269 | 0 | 0 | 160 | 321.9 s (312.7–336.0) |
| DB primary pod force-deleted | 10 / 10 | 24,158 | 0 | 0 | 0 | 4.0 s (4.0–8.3) |

- "Events compared" and "entered Kafka twice" are totals over the 10 runs. No run failed.
- Posts missed by the recorder, recorder reconnects, events sent to the DLQ and new `ingest_gaps` were all 0 as well.
- The PR check on the same commit ran each fault once more, also with 0 lost events and 0 wrong rollup minutes. Storing stopped for 1.1 s (producer), 10.7 s (consumer), 15.1 s (Kafka), 327.0 s (Jetstream) and 4.0 s (DB primary). For Kafka, this was the longest of all runs.
- Output: [raw folder](2026-12-31-phase6-chaos-repeat-raw/). Runs: [10 repetitions](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/52856993108), [PR check](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/52856994913)

## What was fixed, and the effect

| Problem | Before (3 runs) | Changed value | After (11 runs) |
|---|---|---|---|
| Kafka hands over partitions late when the consumer dies | 45.0–46.0 s | session timeout 45 s → 10 s | 10.0–10.8 s |
| Waiting on a connection to a DB address that is gone | 6.0 s, 8.9 s, **139.1 s** | connect timeout 130 s → 3 s | 4.0–8.3 s |

- **The log confirms the cause of the 139 seconds.** In run 4, the first reconnect after the DB went away got no answer. It gave up after 3 seconds with `connection timeout expired`, and the next attempt succeeded. Storing stopped for 8.3 seconds. Without the limit it would have waited 130 seconds here.
- This happened in one of 11 runs, so a handful of runs could easily miss it.

## What this does not prove
- Ten successes do not mean the chance of loss is zero. A problem that occurs in one run out of ten still has about a 35% chance of not showing up in ten runs (ADR-017).
- Times at production data size and on a `t4g.medium` are not measured yet. Each fault will be run once in production.
- The Jetstream block covered only 5 minutes. The 2-hour and 37-hour blocks remain.
