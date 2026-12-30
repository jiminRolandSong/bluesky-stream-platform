# First fault-injection run, CI (2026-12-30)

[한국어](2026-12-30-phase6-chaos-kind.md)

**Result: five faults, one run each, with no lost events and no double counting.** The run did expose a problem: when the consumer is killed, storing stops for about 45 seconds. That is over the 30-second freshness SLO (ADR-015).

This is a first run, once per scenario. It was measured on a kind cluster in GitHub Actions, not on the production server.

## Method
- A shadow recorder (`chaos/shadow.py`) reads the same Jetstream separately from the pipeline and writes down the seq and key of every event. The key of a post is `(uri, rev)`.
- `chaos/inject.sh` causes the fault, and stops the recorder 20 seconds after storing resumes. Once the pipeline has stored everything up to the recorder's last seq, the two are compared.
- **Lost:** an event the recorder has that is in neither the DB nor the DLQ.
- **Duplicates:** the DB never accepts two rows with the same primary key. So the per-minute rollup, where a duplicate could show up, is compared with the actual row counts.
- **Checking the reference:** posts that are in the DB but not in the recorder are counted too. If there are any, the recorder missed something and the run is treated as failed.
- The script also confirms that the fault really happened (exit code 137, new pod, disconnect log, changed primary).

## Results

| Fault | Events compared | Lost | Wrong rollup minutes | Events that entered Kafka twice | Storing stopped for | Slowest store |
|---|---|---|---|---|---|---|
| producer `kill -9` | 64,535 | 0 | 0 | 3,737 | 5.5 s | 10.8 s |
| consumer `kill -9` | 66,030 | 0 | 0 | 0 | **45.5 s** | 45.7 s |
| Kafka pod force-deleted | 64,641 | 0 | 0 | 0 | 5.7 s | 13.0 s |
| Jetstream connection blocked for 5 minutes | 170,174 | 0 | 0 | 4 | 339.0 s | 339.8 s |
| DB primary pod force-deleted | 64,576 | 0 | 0 | 0 | 8.9 s | 12.9 s |

- "Storing stopped for" is the longest time with no new row in the DB. "Slowest store" is the longest time from an event's timestamp to its insert.
- No new range was recorded in `ingest_gaps`. The recorder never disconnected, and it missed 0 posts.
- Full output: [raw folder](2026-12-30-phase6-chaos-kind-raw/), [run](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/52714840078)

## What we learned
- **After a sudden consumer death, storing waits about 45 seconds.** The container itself restarted right away. Kafka does not notice at once that the dead consumer is gone, and gives its partitions to the new one only after the default session timeout of 45 seconds. The measured time nearly equals that default, so we take it as the cause, but we did not confirm it in the broker log. A clean shutdown does not have this wait, because the consumer announces that it is leaving.
- **When the producer dies, some events enter Kafka again.** The cursor is saved once a second, so everything after the last save is received again. 3,737 events went in twice, but the DB and the rollup counted them once.
- **After the block was lifted, storing took about 40 seconds to resume.** The reconnect wait had grown in the meantime (ADR-003, 60 seconds at most).
- Events were arriving in a burst during the runs: about 65,000 in under a minute. Four separate clusters received similar numbers in the same period, so this is not a recorder error.

## What this does not prove
- One success does not mean "always zero loss". Each fault will be run 10 times in CI and once in production ([ADR-017](../adr/017-chaos-verification.en.md)).
- Posts whose `rev` carries a wrong time (such as 1970) are left out of the reference check. They are included in the loss check.
- Times at production data size and on a `t4g.medium` were not measured.

## Remaining scenarios
| Scenario | Status |
|---|---|
| Jetstream blocked for 2 hours and 37 hours | Too long for CI. The method will be decided separately |
| Reproducing loss with a version that stores offsets only in Kafka | Next PR |
| Data disk full | Next PR |
| Replica down, then back | Next PR |
| Long-running transaction and `REPACK` | Next PR |
| PITR from the S3 backup | Done in the Phase 5 rehearsal |
| Spot interruption | Already happened several times in production ([72-hour record](2026-12-26-phase2-72h.en.md)). Never compared against the recorder |
