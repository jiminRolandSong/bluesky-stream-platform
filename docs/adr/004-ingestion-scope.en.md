# ADR-004: Ingestion scope = posts (`app.bsky.feed.post`) create and delete + record account events

[한국어](004-ingestion-scope.md) · English

- Status: Accepted (2026-12-13, PR #2)

## Decision
- Ingest **create and delete** for the posts collection `app.bsky.feed.post`. If an update arrives, store it as an event on the same path (posts are rarely edited, but nothing is dropped).
- `account` and `identity` events arrive regardless of the filter, so they are only recorded in an `account_events` table. Deleting posts in response to account deletion is out of scope.
- Likes, reposts and follows are not ingested.

## Options considered
| Option | Pros | Why rejected |
|---|---|---|
| Posts create only | No ordering problem | Without delete there is no "create → delete order for one record" design to show |
| Posts create + delete | Shows ordering (Kafka key = uri) and idempotency together; volume fits a 4GB node | Chosen |
| Posts + likes | Bigger throughput numbers | Likes are far larger than posts and don't fit 30GB of disk and 4GB of memory. Load testing uses recorded replay instead (planned ADR-021) |

## Rationale
1. Small scope, real depth. Delete is the smallest unit that shows ordering and idempotency design.
2. Official docs: a record may arrive before its delete, and account events arrive regardless of the collection filter.

## Costs
- Daily post volume is still an estimate (millions per day). It is measured in Phase 1 to settle ADR-009's partition size and retention.

## Conditions for revisiting
- Measured Phase 1 volume exceeds the disk plan (30GB with 3 days of raw retention)
