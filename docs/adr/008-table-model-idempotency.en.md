# ADR-008: Tables = event log + per-minute rollup, idempotency key = `(uri, rev)`

[한국어](008-table-model-idempotency.md) · English

- Status: Proposed (verified by Phase 1 measurements)

## Decision
| Table | Key | Contents |
|---|---|---|
| `post_events` | PK `(uri, rev, rev_time)` | one row per post create/update/delete event. `rev_time` is the time extracted from `rev` (a TID) and is the partition key (ADR-009) |
| `post_counts_minute` | PK `(minute, operation)` | events per minute. +1 **only for newly INSERTed rows** |
| `account_events` | PK `(did, source_time_us)` | account/identity events (ADR-004) |
| `ingest_cursor` | PK `(source)` | the producer's Jetstream cursor (ADR-007) |
| `consumer_offsets` | PK `(topic, partition)` | the consumer's next offset (ADR-007) |
| `ingest_gaps` | PK `(detected_at)` | ranges skipped because of the 36-hour limit (ADR-003) |

- The post body stays as-is in `post_events.record` (jsonb); frequently used `created_at`, `langs` and hashtags are extracted into columns.
- No current-state table (`posts`, uri PK). If needed, it can be built from the event log.

## Options considered
| Option | Pros | Why rejected |
|---|---|---|
| Key = `uri` | Fits a state table | Create and delete of one record collapse into one row; not an event log |
| Key = `uri + rev` | Unique per event. `rev` is issued by the PDS, so it is the same from any Jetstream instance | Chosen |
| Key = `seq` | Monotonic | Differs per instance; duplicates slip through after an endpoint switch |
| Also a state table | Fast latest-state lookups | Doubles writes and adds out-of-order handling (`rev`-comparing upserts). Out of scope |
| MV + `REFRESH CONCURRENTLY` instead of rollups | Accurate and simple | Less fresh, and every refresh reads everything |

## Rationale
1. A partitioned table's PK must include the partition key. If the partition key is derived from `rev`, adding `rev_time` to the PK keeps uniqueness equal to `(uri, rev)`, so idempotency holds.
2. Partitioning by a receive time such as `ingested_at` would change on reprocessing and let duplicates slip into another partition. This avoids that trap.
3. Rollups count only rows actually inserted (via `RETURNING`), so reprocessing never double-counts (CLAUDE.md §4-1).

## Costs
- Relies on the assumption that "`rev` is identical for the same commit on any instance". Phase 1 verifies it by receiving from us-east and us-west at once and comparing.

## Conditions for revisiting
- The assumption above breaks (reconsider a key such as `uri + cid`)
