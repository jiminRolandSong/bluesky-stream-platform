# Phase 1 kind integration test and memory measurement (2026-12-19)

[한국어](2026-12-19-phase1-kind-e2e.md)

The full stack ran on a one-node kind cluster on a GitHub Actions runner (ubuntu, 16 GB memory)
and received real Jetstream (us-east, `app.bsky.feed.post`) for about 2 minutes.
Failed runs are kept as they are (CLAUDE.md §4-6).

## Runs

| Run | Result | Summary |
|---|---|---|
| [50514226331](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/50514226331) | Failed | Connected, but `post_events` had 0 rows after 180 s. Cause: v2 frames are `{"$type": "message", "payload": {"$type": "...#commit"}}`, and the code read the outer `$type`, so every event was skipped as "not stored" |
| [50515120457](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/50515120457) | Passed | After `event_type()` in `producer/envelope.py` was fixed to read the `$type` inside the payload |
| [50515890006](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/50515890006) | Passed | Added DLQ reason output |

## Data received (at check time)

| Run | post create | post delete | post update | identity | account | rollup sum = events | DLQ (app) |
|---|---|---|---|---|---|---|---|
| 50515120457 | 142 | 7 | 1 | 114 | 0 | yes | 0 |
| 50515890006 | 135 | 7 | 0 | 118 | 2 | yes | 0 |

- Offset 3 on `jetstream.dlq` comes from the test messages that `deploy/k8s/kafka/verify.sh` writes. The app (producer and consumer) sent 0 DLQ messages.
- Identity and account events arrive even when `collections` selects only posts. Per ADR-004 they are stored in `account_events`.

## Memory (MiB, cgroup `memory.current`, about 2 minutes after ingestion started)

| Pod | 50515120457 | 50515890006 | ADR-002 budget |
|---|---|---|---|
| kafka-0 | 445 | 443 | 1024 (limit 1Gi) |
| pg-1 (primary) | 114 | 134 | PostgreSQL total 1024 |
| pg-2 (replica) | 83 | 105 | (counted above) |
| producer | 32 | 32 | 128 (limit) |
| consumer | 27 | 27 | 128 (limit) |
| App pods total | 701 | 741 | |
| Whole kind node (docker stats) | 1,566 (1.566GiB) | 1,545 (1.545GiB) | t4g.medium 4GiB |

The whole node includes the K8s control plane and the CloudNativePG operator.
After only 2 minutes the PostgreSQL cache is still filling. 72-hour numbers will be measured again on EC2 in Phase 2.
