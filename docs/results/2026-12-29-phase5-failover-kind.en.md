# Automatic failover experiment in CI (2026-12-29)

[한국어](2026-12-29-phase5-failover-kind.md)

**Result: the primary was replaced in three different ways, and the system recovered on its own every time with no loss.** Writes stopped for about 4 seconds in a planned switchover, 3 to 18 seconds in a pod deletion, and about 52 seconds when the database stayed up but stopped answering.

These numbers come from a kind cluster on GitHub Actions, not from production. The database is small and the machine is fast, so production may take longer.

## Method
- The full stack (kind, CloudNativePG 1.31.0, PostgreSQL 19.0, async replication) was receiving the live Jetstream.
- `chaos/failover.sh` replaces the primary while `chaos/probe.py` writes one row to the database every 0.2 seconds. The write outage is the longest time without an acknowledged write.
- Loss is checked in two ways.
  - Is every row the database acknowledged present on the new primary?
  - Is every event that passed through Kafka during the experiment in the database? The per-minute rollup is also compared with the actual row counts.

| Mode | What it does | What it imitates |
|---|---|---|
| `switchover` | Asks the operator to move to the replica | Planned work |
| `delete` | Deletes the primary pod | A pod disappears. PostgreSQL still gets a stop signal |
| `freeze` | Freezes the primary container | Connections stay open but nothing answers |

## Results

| Run | Mode | Write outage | New primary | Replica back | Acknowledged rows lost | Events checked | Events missing | Wrong rollups |
|---|---|---|---|---|---|---|---|---|
| 1 | switchover | 4.1 s | 4 s | 9 s | 0 / 179 | 2,168 | 0 | 0 |
| 1 | delete | 3.6 s | 3 s | 8 s | 0 / 175 | 1,964 | 0 | 0 |
| 2 | switchover | 4.3 s | 3 s | 9 s | 0 / 180 | 1,944 | 0 | 0 |
| 2 | delete | 2.8 s | 2 s | 5 s | 0 / 166 | 1,815 | 0 | 0 |
| 2 | freeze | 52.5 s | 51 s | 58 s | 0 / 184 | 4,614 | 0 | 0 |
| 3 | switchover | 4.3 s | 3 s | 9 s | 0 / 180 | 1,902 | 0 | 0 |
| 3 | delete | 18.0 s | 18 s | 22 s | 0 / 174 | 2,451 | 0 | 0 |
| 3 | freeze | 51.4 s | 51 s | 57 s | 0 / 183 | 4,133 | 0 | 0 |

- "New primary" and "Replica back" are measured from the start, in whole seconds.
- The producer and consumer never restarted. After losing the connection, the consumer retried every 2 seconds and read again from the offset stored in the database.
- Run 1 has no `freeze`. In the log of run 1, `delete` is called `kill`.
- Full output: [raw folder](2026-12-29-phase5-failover-kind-raw/). Runs [1](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/52633756355), [2](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/52635369159), [3](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/52637222465)

## Why the times differ
Most of the difference comes from the old primary's Lease. To avoid two primaries, CloudNativePG does not start a new one until the old primary releases the Lease or it expires (15 seconds by default). This is inferred by matching the measured times with that default. We did not look at the Lease itself.

- **switchover:** the old primary stopped cleanly and released the Lease, so there was no wait.
- **delete:** the pod is deleted with no grace period, so if it dies before releasing the Lease, the wait is 15 seconds. It took about 3 seconds twice and 18 seconds once. **Plan for 18 seconds in production.**
- **freeze:**
  1. About 36 seconds (run 2): the unresponsive container was killed and the consumer's connection dropped. This looks like the time Kubernetes spent waiting through several failed health checks.
  2. About 15 seconds: until the Lease expired and the new primary was up.

## What this does not prove
- **Async replication does not always lose nothing.** Here the replica was following almost immediately. If the primary is lost while the replica is behind, the last commits can disappear. Even then the offset disappears in the same transaction, so the events are read again from Kafka (ADR-007). Phase 6 will reproduce this case.
- **Failover does not cover losing the node.** The primary and replica run on the same node (ADR-002). That case is handled by PITR from the S3 backup.
- Timing at production data size has not been measured yet.
