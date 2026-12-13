# ADR-005: Message = normalized JSON envelope, validation = hand-written function, failures = DLQ

[한국어](005-message-envelope-dlq.md) · English

- Status: Accepted (2026-12-13, PR #2)

## Decision
- The producer does not forward the raw Jetstream payload; it converts it into the **envelope** below before writing to Kafka. The value is JSON; the key follows ADR-006.

| Field | Type | Description |
|---|---|---|
| `kind` | text | `commit` or `account` |
| `did` | text | account DID |
| `collection`, `rkey`, `operation` | text | commits only. operation is create / update / delete |
| `uri` | text | `at://{did}/{collection}/{rkey}` (commits) |
| `rev`, `cid` | text | the commit's repo revision (TID) and record CID. Deletes have no cid |
| `record` | object | record body for create/update. null for delete |
| `source_seq` | bigint | Jetstream `seq` (cursor and debugging) |
| `source_time_us` | bigint | Jetstream event time |
| `received_at` | text | producer receive time (ISO 8601, for latency) |
| `schema_version` | int | envelope version, starting at 1 |

- Validation is **one function using only the standard library** (`validate_event`). It checks required fields, types, the `operation` value and the `uri` format.
- Failed messages are not dropped; they go to `jetstream.dlq` as {raw bytes (base64), failure reason, `source_seq`, received at}. Messages the DB rejects on the consumer side (for example a constraint violation) go to the same DLQ with the original topic, partition and offset.

## Options considered
| Option | Pros | Why rejected |
|---|---|---|
| Raw payload | Simplest producer | The consumer must know Jetstream's format, and there is nowhere to put latency fields |
| Pydantic | Declarative, widely used | Adds a dependency. About ten fields; a function is enough (CLAUDE.md §6 standard library first) |
| Avro + Schema Registry | Can show schema evolution | Adds a registry to run and memory to spend; too big for a 4GB node and this scope |
| Hand-written validation function + JSON | The reviewer can explain every line | Chosen |

## Rationale
1. The envelope decouples the consumer from Jetstream changes, and `received_at` makes end-to-end latency measurable.
2. "Zero loss" can only be claimed if bad messages go to a DLQ instead of being dropped.

## Costs
- No schema-evolution tooling. Changing the envelope means bumping `schema_version` and having the consumer read both versions.

## Conditions for revisiting
- More than one consumer, or three or more envelope versions (consider a Schema Registry)
