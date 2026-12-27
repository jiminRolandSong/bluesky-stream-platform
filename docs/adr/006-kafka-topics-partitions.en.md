# ADR-006: Topics = `jetstream.events` + `jetstream.dlq`, key = `uri`, 3 partitions, 24-hour retention

[한국어](006-kafka-topics-partitions.md) · English

- Status: Accepted (2026-12-13, PR #2)

## Decision
| Topic | Partitions | Key | Retention | Purpose |
|---|---|---|---|---|
| `jetstream.events` | 3 | `uri` for commits, `did` for account events | 24 hours, 1GB cap per partition | normal events |
| `jetstream.dlq` | 1 | none | 7 days | validation/load failures |

- With a single broker, replication factor is 1 and `min.insync.replicas=1`. Losing the broker disk is recovered through Jetstream's 36-hour replay (the producer cursor only advances after the Kafka ack).
- The maximum size of one message is 10MiB on both topics (`max.message.bytes`). Added because a single event over the 1MB default stopped ingestion on 2026-12-26 (correction, 2026-12-27). The calculation is in `common/limits.py`.
- Topics are not auto-created (`auto.create.topics.enable=false`); they are created from manifests.

## Options considered
| Option | Pros | Why rejected |
|---|---|---|
| Key = `did` | Per-account ordering | Bot accounts become hot partitions |
| Key = `uri` | Smallest unit that keeps per-record order (create → delete), even spread | Chosen |
| No key | Best spread | Breaks delete ordering |
| Topic per collection | Cleaner schemas | Only one collection, so no gain |
| 6 partitions | Higher parallelism ceiling | Starts with one consumer. Partitions can be added but not removed, so start small |

## Rationale
1. Events for the same `uri` land in the same partition in order, so one consumer processes the create before the delete.
2. 24-hour retention assumes consumer or DB failures are fixed within a day. Beyond that, offsets fall out of retention, which is an alert condition (Phase 3).
3. 3 partitions × 1GB keeps Kafka within the 30GB disk.

## Costs
- Replication factor 1 means low durability in Kafka itself. Because recovery relies on Jetstream replay, a Kafka disk failure combined with more than 36 hours causes loss. That case is still recorded in `ingest_gaps`.

## Conditions for revisiting
- Lag grows enough to need multiple consumers
- The cluster grows to two or more nodes (revisit replication factor)
