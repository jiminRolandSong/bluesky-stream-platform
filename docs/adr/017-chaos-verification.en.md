# ADR-017: Fault verification = event-by-event comparison with a shadow recorder, 10 CI runs + 1 production run per fault

[한국어](017-chaos-verification.md) · English

- Status: Accepted (2026-12-30, number of runs decided by Jimin in chat; the pass criteria are confirmed by merging this PR)

## Decision
- **Reference:** a shadow recorder (`chaos/shadow.py`) that reads the same Jetstream separately from the pipeline. Posts are compared by `(uri, rev)`, account events by `(did, event time)`. It does not share the producer's parsing code.
- **Lost:** an event the recorder has that is in neither the DB nor the DLQ, except the "events the server does not send again" below.
- **Events the server does not send again:** counted separately from loss only when both of these hold. The count is shown next to the loss in the result tables (correction, 2027-01-02).
  1. The event does not arrive even when the recorder itself asks Jetstream for the same range again.
  2. Afterwards the same post was edited or deleted, or there was an event for that account.
- **Duplicate:** a minute whose rollup differs from the actual row count. The primary key blocks identical rows (ADR-008), so the rollup is where a duplicate could remain.
- **Pass:** 0 lost, 0 wrong rollup minutes, 0 new `ingest_gaps`, and 0 posts missed by the recorder. There must also be evidence that the fault really happened. The exception is a block longer than the rewind limit (36 hours), where being recorded in `ingest_gaps` is the pass.
- **Repetitions:** 10 runs per fault in CI (kind) and 1 on the production server. A person approves each production run. Production only gets faults that cannot lose data: killing the producer, the consumer and Kafka, and blocking Jetstream for 5 minutes. Database failover uses the values measured in Phase 5 (correction, 2027-01-02).
- Failed runs stay in the result documents and count toward the total (CLAUDE.md §4-6).

## Options considered
| Option | Advantage | Verdict |
|---|---|---|
| Compare Kafka with the DB | Nothing extra to receive | Cannot see events the pipeline never received. It was enough for the failover experiment (Phase 5) |
| Check `ingest_gaps` only | Always available in production | Records only the loss the pipeline itself noticed |
| Shadow recorder | Counts independently of pipeline bugs | Chosen |
| 10 CI runs only | Production never stops | Recovery time at production data size stays unknown |
| 5 CI runs + 1 production run | Half the CI time | More likely to miss an occasional problem |
| 10 CI runs + 1 production run | Gives both repetition and real-server numbers | Chosen |

## Rationale
1. Results vary between runs. In the failover experiment, deleting the pod took 18 seconds in only one of three runs ([results](../results/2026-12-29-phase5-failover-kind.en.md)).
2. The same code prevents loss in CI and in production. CI provides the repetitions, and production confirms the recovery time.

## Costs
- Ten successes do not prove that the chance of loss is zero. A problem that occurs in one run out of ten still has about a 35% chance of not showing up in ten runs.
- The recorder also depends on Jetstream. Events that Jetstream fails to send to both sides cannot be detected.
- Each production run briefly stops ingestion or storing, and that time counts against the SLO.

## Corrections
- 2027-01-02: in 7 of 10 runs that really cut Jetstream off for 2 hours, 677–1,267 of about 1.6 million events were not in the DB. All of them were events whose post or account changed during the outage, and separate runs were missing the same events. We take this as Jetstream leaving out old events of posts that are gone when it replays, and Jimin decided to count them separately from loss and publish the number.
- 2027-01-02: production experiments were cut to 4. In CI, deleting the Kafka disk lost events when the recovery procedure was skipped, and filling the disk stopped storing for up to 423 seconds. Jimin decided not to test such faults on production data. The cost is that their recovery times are known only from CI.

## When to revisit
- When any of the 10 CI runs loses an event. After fixing the cause, that fault starts over with 10 new runs.
- When new outputs or rollups add more places where a duplicate could remain
