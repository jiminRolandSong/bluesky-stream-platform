# ADR-003: Jetstream = v2, pinned to us-east, `seq` cursor, exponential-backoff reconnects, gaps beyond 36 hours are recorded

[한국어](003-jetstream-cursor-reconnect.md) · English

- Status: Accepted (2026-12-13, PR #2)

## Decision
- **Endpoint:** pinned to Jetstream v2 `wss://jetstream.us-east.bsky.network`, in the same us-east region as the EC2 instance.
- **Filter:** `collections=app.bsky.feed.post`. The collection filter applies only to commit events; `account` and `identity` events still arrive (ADR-004 decides what to do with them).
- **Cursor:** the event's `seq`. On reconnect, append `?cursor=<last seq fully acked by Kafka>`. The cursor is inclusive, so that event arrives once more; the DB's unique constraint absorbs the duplicate.
- **Reconnect:** after a disconnect, wait 1 second, doubling up to 60 seconds, with ±20% jitter. Reset the wait to 1 second once a connection has lasted 60 seconds or has moved the cursor forward (correction, 2026-12-27).
- **Beyond the lookback:** if the `seq` cursor is older than the 36-hour lookback, the server rejects it with HTTP 400 (`CursorTooOld`). The producer then reconnects with a very old timestamp cursor (`10^15`, in 2001). A timestamp cursor is not rejected: the server sends an `info` message (`name: OutdatedCursor`), then streams from the oldest retained event (correction, 2027-01-01). The `seq` of the first event after it is the new floor. Record (last cursor, new floor, detected at) in `ingest_gaps` and keep consuming. Loss is never hidden.
- **Switching endpoints (us-west):** `seq` differs per instance. A human decides on a switch, and the cursor is the last event's `time_us` minus 10 seconds (the live tail maps a microsecond-timestamp cursor to the nearest `seq`). The DB absorbs the duplicates from the 10-second overlap.

## Options considered
| Option | Pros | Why rejected |
|---|---|---|
| v1 + rewind `time_us` a few seconds | More material online | Legacy. `time_us` differs per instance, so the rewind width is a guess |
| v2 + `seq` cursor | Monotonic, inclusive so the boundary is clear, reports >36h with an error (CursorTooOld) | Chosen |
| Automatic us-east/us-west failover | Higher availability | `seq` is incompatible across instances, so the logic is complex and hard to explain. Only manual switching is covered, as a fault scenario |

## Rationale
1. Official docs: v2 is recommended for new projects, the `seq` cursor is inclusive, delivery is at-least-once, and the live socket lookback is 36 hours on Bluesky-hosted instances (checked 2026-12).
2. The over-limit notice + new floor means there is no "silent loss". Loss becomes a measurable event.

## Costs
- No automatic failover during a us-east outage. It shows up directly in the ingestion-availability SLO.

## Corrections
- 2026-12-23: this ADR first described the over-limit case as "HTTP 400 + new floor". During Phase 1 we found the real server announces it with an `info` message `OutdatedCursor`, so only the wording changed (`producer/ingest.py`). The decision (record and resume, never hide loss) is unchanged.
- 2026-12-27: at first only connections that lasted 60 seconds reset the wait. While receiving a backlog, connections dropped about every 14 seconds (cause unconfirmed), so the wait kept growing even though data was arriving. A connection that moved the cursor forward now resets it too. Connections that drop without receiving anything still back off up to 60 seconds.
- 2027-01-01: the 2026-12-23 correction was only half right. `OutdatedCursor` is sent only for timestamp cursors, while the `seq` cursor we use is rejected with HTTP 400. The earlier code kept reconnecting with the same cursor, so after an outage of more than 36 hours ingestion would not have come back on its own and nothing would have been written to `ingest_gaps`. A Phase 6 experiment found it. The longest ingestion outage recorded in production is about 9 h 38 min, so it has not happened there yet. The decision (record and resume, never hide loss) is unchanged.

## Conditions for revisiting
- Jetstream v2 changes its cursor or lookback behaviour
- us-east outages burn the SLO budget twice or more in a month
