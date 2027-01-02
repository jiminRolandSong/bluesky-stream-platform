# Production failover and PITR rehearsal (2027-01-02)

[한국어](2027-01-02-phase5-failover-pitr.md)

**Results**
- **Failover:** the production primary was replaced twice, and the system recovered on its own both times. Writes stopped for 7.0 and 22.8 seconds, and no events were missing.
- **PITR:** rebuilding the database on an empty server from the S3 backup alone took 23 min 29 s. Row counts and fingerprints matched production in all 4 hours compared.
- **What failed:** the restore script ended with `FAIL` partway. The restore itself kept running, and the rest was measured with a script fixed on the temporary server.

## Against the targets

| | Target | Measured |
|---|---|---|
| RTO (time to bring the database back after losing the server) | 30 min or less | 23 min 29 s from server boot, 23 min 51 s from the start of `terraform apply` |
| RPO (time lost when the server is lost) | 5 min or less | **Not measured directly.** WAL reached S3 at a median interval of 59 s and a maximum of 306 s (2026-12-29, 24 hours) |

- The RTO leaves out noticing the failure, deciding what to do, and restarting Kafka and the apps.
- Losing the server loses the WAL that has not reached S3 yet, so the RPO is estimated from the WAL interval. It is usually about a minute, and the longest interval was 6 seconds over the target.
- Events from the lost period can be fetched again from Jetstream within 36 hours (ADR-003). That procedure has not been tested yet.

## 1. Production failover
`chaos/failover.sh` ran on the production node once with `switchover`, then once with `delete`. The method is the same as in the [CI experiment](2026-12-29-phase5-failover-kind.en.md).

| | switchover | delete |
|---|---|---|
| Start (UTC) | 01:05:39 | 01:10:10 |
| Write outage | 7.0 s | 22.8 s |
| New primary | 6 s | 23 s |
| Consumer storing again | 10 s | 26 s |
| Replica back | 19 s | 35 s |
| Acknowledged rows lost | 0 / 212 | 0 / 210 |
| Events missing | 0 / 2,313 | 0 / 65,894 |
| Wrong rollups, new ingest gaps | 0, 0 | 0, 0 |
| Write outage in CI | 4.1–4.3 s | 2.8–18.0 s |

- The apps did not restart in either run.
- The 22.8 s in `delete` looks like the case that waits for the old primary's lease (15 s by default) to expire. The lease record was not checked directly.
- `delete` checked many more events because incoming events surged around that time, from about 5 thousand per 2 minutes to a peak of about 130 thousand (Grafana `jetstream_events_total`). The cause of the surge was not checked.
- WAL archiving recorded one failure during each change (01:05:44, 01:10:32) and then succeeded again (01:06:56, 01:10:39).

## 2. PITR rehearsal
`infra/terraform/restore` created a temporary server (t4g.medium), and the restore target was 2027-01-02 00:58:07 UTC.

| Step | Time |
|---|---|
| Boot to restore start (k3s, operators) | 87 s |
| Fetching the base backup (taken 21 hours earlier) | 170 s |
| WAL replay (1,432 files) | 1,072 s |
| The rest (pod start, time between steps, database ready) | 80 s |
| **Total** | **1,409 s (23 min 29 s)** |

- About three quarters of the time is WAL replay. Base backups run once a day, so a restore is short right after a backup and long just before the next one. This one replayed 21 hours, which is near the long end.
- The last restored write is 0.15 s before the target. It means the restore stopped at the right moment. It is not the RPO.
- The restored database is 20 GB.

**Comparison with production.** `chaos/pitr-check.sql` ran on both sides with the same cutoff.

| Hour (UTC) | Rows (same on both sides) | Fingerprint |
|---|---|---|
| 01-01 21:00 | 245,868 | Same |
| 01-01 22:00 | 167,458 | Same |
| 01-01 23:00 | 178,942 | Same |
| 01-02 00:00 (up to the cutoff) | 158,576 | Same |

Both sides had 0 minutes with a wrong rollup. Only these 4 hours were compared, not the whole database.

**The failed attempt.** `chaos/pitr-restore.sh` ended with `FAIL: 복구 Job이 생기지 않음` ("no recovery Job appeared"). The script waited for a recovery Job, but CloudNativePG 1.31 restores in an init container of the `pg-restore-1` pod. This PR fixes it, but the fixed script has not been run through a full restore.

The temporary server, its IAM role and its disk were all deleted afterwards.

## What this does not prove
- **The node was not really lost.** The production node kept running.
- **Only the database was restored.** The steps that fix the producer cursor and consumer offsets when Kafka is lost too ([runbook](../runbooks/pitr-rehearsal.en.md)) were not tested.
- **Each was measured once.** Times may differ next time.

## Raw data
The [raw folder](2027-01-02-phase5-failover-pitr-raw/) has the script output as it was. Only an excerpt of the PostgreSQL recovery log remains. The full log was deleted with the temporary server before it was copied.
