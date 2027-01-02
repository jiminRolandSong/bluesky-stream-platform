# Losing all Kafka data, CI (2027-01-02)

[한국어](2027-01-02-phase6-kafka-lost.md)

**Result: with the recovery procedure, no events were lost in any of 10 runs.** When Kafka was only recreated, without the procedure, events were lost in all 10 runs, and `ingest_gaps` did not show it. The consumer now records this loss.

This was measured on a kind cluster in GitHub Actions, not on the production server.

## Why events are lost

The producer moves its cursor forward once Kafka has an event. Events the consumer has not stored yet exist only in Kafka at that point. If the Kafka disk disappears, so do they, and the cursor has already passed them, so they are not received again.

**Recovery procedure:** stop the apps, move the cursor back to an event stored 10 minutes before storing stopped, delete the old consumer offsets, and start the apps ([runbook](../runbooks/kafka-lost.en.md), [SQL](../../db/recover-kafka-lost.sql)).

## Method

The consumer was stopped for 60 seconds to build up events that were not stored. Then the Kafka pod and its disk (PVC) were deleted and recreated empty. One side followed the recovery procedure. The other only started the consumer again. Events received separately by the recorder were compared with the database one by one (ADR-017).

## Results

| | Runs | Events compared | Messages not stored when deleted | Lost | Wrong rollups | `ingest_gaps` | From the start of the fault until storing resumed: median (min–max) |
|---|---|---|---|---|---|---|---|
| With the procedure | 10 | 113,722 | 31,393 | **0** | 0 | 0 rows | 98 s (97–99) |
| Cursor not moved back | 10 | 175,927 | 81,288 | **85,293** (2,341–54,970 per run) | 0 | 0 rows | 94 s (93–95) |

- The times include the 60 seconds the consumer was stopped on purpose. In production, the time a person takes to follow the procedure is added.
- More events were lost than the "messages not stored" count, most likely because events that arrived between the count and Kafka's death disappeared too. In run 4 the difference was 3,778, during a burst of events.
- Events the server did not resend, events sent to the DLQ, posts the recorder missed and recorder reconnects were all 0.
- The first single check of each gave the same result (0 lost with the procedure, 2,673 without).
- Output: [raw folder](2027-01-02-phase6-kafka-lost-raw/). Runs: [10 repeats](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/53236910704), [first check](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/53235397047)

## Making the loss visible

In the experiment above, skipping the procedure lost events **silently**. When offsets in the new Kafka were lower than the ones in the database, the consumer just started reading from the beginning. That breaks the rule that loss is never hidden (CLAUDE.md §4-5).

**Fix:** if the database has a position but messages start again from offset 0, the consumer writes one row per partition to `ingest_gaps`. That triggers the "Data loss" alert.

| After the fix | With the procedure: lost | With the procedure: `ingest_gaps` | Without: lost | Without: runs recorded |
|---|---|---|---|---|
| First 10 runs | 0 | 0 rows | 22,481 | **9 / 10** |
| 10 runs after correcting the order of the test | 0 | 0 rows | 99,804 | **10 / 10** |

- 1 of the first 10 runs was not recorded. During a burst of events, the new Kafka collected more messages than the old offsets (702–795) before the consumer started. Offsets alone then cannot show that Kafka is new.
- The order of the test also differed from the runbook (the producer was running while Kafka was recreated). It now stops both apps first, as in the runbook, and starts the consumer first. The "Results" table above was measured with the old order.
- **A limit remains.** If the consumer starts after the new Kafka has collected more messages than the old offsets, it still does not notice. Offsets in production keep growing, so the longer Kafka has been running, the less likely this is.
- Runs: [first 10](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/53253110482), [10 after correcting the order](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/53258275739)

## What this experiment does not prove

- No node was really lost. The database stayed alive. The procedure has never been run on a database restored from the S3 backup.
- It did not create a long consumer backlog, where the stored position differs widely between partitions. The SQL starts from the partition that stopped first, and that part was only checked with unit tests.
- The cluster was new and its database small. How long the SQL takes at production size was not measured.
- Messages in `jetstream.dlq` disappear with Kafka, and this procedure may not bring them back.
- 10 successful runs do not mean the probability of loss is 0 (ADR-017).
