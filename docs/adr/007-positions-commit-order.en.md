# ADR-007: Positions = producer cursor stored in the DB after the Kafka ack, consumer offset in the same DB transaction as the data

[한국어](007-positions-commit-order.md) · English

- Status: Accepted (2026-12-13, PR #2)

## Decision
There are two position points. Both **advance only after the next stage has surely received the data** (CLAUDE.md §4-2).

**Producer (Jetstream cursor)**
1. Send each event to Kafka with its `seq` (`acks=all`, `enable.idempotence=true`).
2. Keep the set of `seq` values not yet acked and remove each one when its ack arrives. With 3 partitions, ack order can differ from `seq` order.
3. **Safe cursor = (smallest un-acked seq) − 1**. Every second, UPDATE this value into the `ingest_cursor` table.
4. If the DB write fails (for example during failover), only retry; ingestion does not stop. A lagging cursor only means more duplicates on restart, never loss.
5. If Kafka stops responding long enough to fill the send buffer, stop reading from Jetstream (the cursor stays put).
6. Receive at most 500 events per second (correction, 2026-12-27). Receiving a backlog much faster than the consumer stores it exceeds the Kafka retention cap, and events are deleted before they are stored. 101,770 events were deleted this way on 2026-12-27. The first 100,000 events pass without the limit, because short bursts in live traffic delayed storage by up to 91 seconds. This allowance refills at 500 per second. The cost is a longer catch-up after a long stop.

**Consumer (Kafka offset)**
1. Build batches of up to 500 messages or 1 second.
2. In one transaction: INSERT events `ON CONFLICT DO NOTHING RETURNING` → add +1 to rollups only for newly inserted rows → UPSERT (topic, partition, next offset) into `consumer_offsets` → **COMMIT**.
3. On start or on a new partition assignment, read offsets from `consumer_offsets` and `seek`. The Kafka-side offset commit happens asynchronously after the DB commit and is used **only for lag monitoring**.

## Options considered
| Option | Pros | Why rejected |
|---|---|---|
| Commit consumer offsets only to Kafka (after the DB commit) | Most common approach | With async replication, if the primary dies, unreplicated transactions vanish while the offset has already moved on: **real loss**. A bug to reproduce on purpose in Phase 6 |
| Store consumer offsets in the same DB transaction | Data and offset survive or vanish together, so after failover reading resumes from the earlier offset and heals itself | Chosen |
| Kafka transactions (read-process-write) | Exactly once inside Kafka | The output is PostgreSQL, outside Kafka's transaction scope |
| Producer cursor in a compacted Kafka topic | Producer does not depend on the DB | Must read to the end of the topic on startup; more to explain. A DB table is easy to inspect |
| Producer cursor in a local file | Simplest | Lost when the pod comes up on another node or a new volume |

## Rationale
1. With data and position in the same transaction, "data written but position not advanced" (or the reverse) cannot happen by construction.
2. The remaining duplicates (inclusive cursor, producer restarts, Kafka redelivery) are all absorbed by ADR-008's `(uri, rev)` unique constraint.

## Costs
- Offsets shown by Kafka tools (`kafka-consumer-groups`) can trail the DB slightly. The DB holds the real position; the runbook says so.
- The producer depends on the DB. If the DB is down for long, cursor saves stop and the replay on restart grows.

## Conditions for revisiting
- A second output besides PostgreSQL is added
