# ADR-004: Ingestion scope = posts (`app.bsky.feed.post`) create and delete + record account events

[한국어](004-ingestion-scope.md) · English

- Status: Accepted (2026-12-13, PR #4). Whether to include likes is updated here after Phase 1 measurement

## Decision
- Ingest **create and delete** for the posts collection `app.bsky.feed.post`. If an update arrives, store it as an event on the same path (posts are rarely edited, but nothing is dropped).
- `account` and `identity` events arrive regardless of the filter, so they are only recorded in an `account_events` table. Deleting posts in response to account deletion is out of scope.
- Reposts and follows are not ingested.
- **Likes (`app.bsky.feed.like`) are decided after Phase 1 measurement.** Until then they are not ingested.
  - In Phase 1, measure event counts and bytes for posts and likes for 1–2 days (a measurement script that only reads the stream and writes nothing to the DB).
  - If the disk usage computed from the measurement fits the plan (30GB data EBS), add likes. Raw likes are then kept for only 6–12 hours, and only per-post and per-minute aggregates are kept long term.
  - If it exceeds the plan, likes stay excluded.

## Options considered
| Option | Pros | Why rejected |
|---|---|---|
| Posts create only | No ordering problem | Without delete there is no "create → delete order for one record" design to show |
| Posts create + delete | Shows ordering (Kafka key = uri) and idempotency together; volume fits a 4GB node | Chosen |
| Posts + likes, decided now | Bigger throughput numbers and results like "likes per minute" | The view that likes are several times the volume of posts is an estimate, not a measurement, so we don't yet know if it fits 30GB of disk and 4GB of memory |
| Exclude likes permanently | Simplest | Gives up handling a large stream based only on an estimate |
| **Decide likes after Phase 1 measurement** | Decided by numbers, not estimates | Chosen (together with posts create + delete above) |

## Rationale
1. Small scope, real depth. Delete is the smallest unit that shows ordering and idempotency design.
2. Official docs: a record may arrive before its delete, and account events arrive regardless of the collection filter.

## Costs
- The likes decision is deferred to Phase 1. The Phase 1 measurement is kept in `docs/results/`.
- Daily post volume is still an estimate (millions per day). It is measured in Phase 1 to settle ADR-009's partition size and retention.

## Conditions for revisiting
- When the Phase 1 likes/posts volume measurement is done (settles whether likes are included)
- Measured Phase 1 volume exceeds the disk plan (30GB with 3 days of raw retention)
