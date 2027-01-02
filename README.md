# Bluesky Stream Platform

English · [한국어](README.ko.md)

A real-time pipeline that ingests every new Bluesky post from Jetstream through Kafka into PostgreSQL, running **24/7** since 2026-12-20.
The focus is operations: resuming after a disconnect without loss or duplicates, SLOs and alerts, PostgreSQL design, and an honest record of what broke.

> **Status (2027-01-02):** Phases 0–3 are done. Phase 4 (database design) is deployed, with two production checks left in early January. Phase 5 (failover and point-in-time recovery) is measured in production. See the [roadmap](#roadmap).

**[Live dashboard (Grafana)](https://orangehallway460.grafana.net/public-dashboards/2f99996e32f5510f98fc7791b678525b)**: ingestion, storage delay, Kafka lag, and disk use on the production server.

## Architecture

```
Jetstream v2 ──► producer ──► Apache Kafka 4.x (KRaft) ──► consumer ──► PostgreSQL 19 (CloudNativePG, primary + replica)
                    │                                                     └─ Barman Cloud plugin → S3 (backups + WAL)
                    └─► DLQ topic
OpenTelemetry SDK + Collector → Grafana Cloud · single-node k3s on EC2 t4g.medium Spot · Terraform + GitHub OIDC
```

- **No loss on restart.** The producer saves its Jetstream cursor only after Kafka acks. The consumer saves its Kafka offset in the same database transaction as the data ([ADR-007](docs/adr/007-positions-commit-order.en.md)).
- **No duplicates.** Reading an event twice changes nothing: the primary key rejects the repeat, and the per-minute rollup counts only newly inserted rows ([ADR-008](docs/adr/008-table-model-idempotency.en.md)).
- **Loss is recorded, not hidden.** Messages that fail validation go to a DLQ topic. Gaps that are detected go to the `ingest_gaps` table and trigger an alert.
- **Hourly partitions, 3-day retention.** Old partitions are dropped instead of deleted row by row ([ADR-009](docs/adr/009-partitioning-retention.en.md)).

All 16 design decisions, with the rejected options, are in the [ADR index](docs/adr/README.md).

## Results so far

| What | Result | Record |
|---|---|---|
| First 72-hour run | **Failed.** The consumer ran out of memory 994 times, and only about 10% of minutes had stored posts | [2026-12-23](docs/results/2026-12-23-phase2-72h.en.md) |
| Second 72-hour run | **Passed.** 9 Spot interruptions, all recovered automatically. All 4,320 minutes have data, and no new loss was recorded | [2026-12-26](docs/results/2026-12-26-phase2-72h.en.md) |
| Real outage | Ingestion stopped for 9 h 38 min on one oversized message. During recovery Kafka deleted 101,770 events before they were stored. All were fetched again | [2026-12-27](docs/results/2026-12-27-ingest-outage.en.md) |
| First real alert | A burn-rate alert fired on a real delay, and the email arrived within about a minute | [2026-12-27](docs/results/2026-12-27-first-alert.en.md) |
| Automatic failover (CI only) | Writes stopped for 3–18 s when the primary pod was deleted and about 52 s when it froze. No events were lost | [2026-12-29](docs/results/2026-12-29-phase5-failover-kind.en.md) |
| Automatic failover (production) | Writes stopped for 7.0 s in a planned switchover and 22.8 s when the primary pod was deleted. No events were lost | [2027-01-02](docs/results/2027-01-02-phase5-failover-pitr.en.md) |
| Restore from S3 on an empty server | The database was back in 23 min 29 s, and all 4 hours compared matched production | [2027-01-02](docs/results/2027-01-02-phase5-failover-pitr.en.md) |
| Dropping a partition vs deleting rows (local) | Removing one day of rows wrote 2.5 MB of WAL with `DROP` and 367–418 MB with `DELETE` + `VACUUM` | [2026-12-29](docs/results/2026-12-29-phase4-drop-delete-repack.en.md) |
| Index comparison (local) | The primary key and partitions were enough for 4 of 5 representative queries, so no index was added | [2026-12-29](docs/results/2026-12-29-phase4-index.en.md) |

"CI only" and "local" results did not run on the production server. More measurements are in [`docs/results/`](docs/results/).

## SLOs

Measured over a rolling 28 days ([ADR-015](docs/adr/015-slo-error-budget.en.md)). Collection started on 2026-12-27, so there is no 28-day value yet.

| SLO | Target | 24 hours to 12-28 12:00 UTC |
|---|---|---|
| New posts stored within 30 seconds | 97% | 99.87% |
| Minutes with ingestion running | 97% | 99.79% |
| Recorded loss | 0 | 0 |

97% is a low target on purpose. It is what one Spot node under a $25 monthly cap can promise, and interruptions count against it.
Eight Grafana alerts send email, and each has steps in the [alert runbook](docs/runbooks/alerts.en.md).

## Known limits

- **One node.** The primary and replica share a server, so failover does not cover losing it. Restoring the database from S3 covers that and has been rehearsed once ([runbook](docs/runbooks/pitr-rehearsal.en.md)). Recovering from a lost Kafka disk has been tested 10 times in CI ([result](docs/results/2027-01-02-phase6-kafka-lost.en.md)), but the two have not been run one after the other on a new server.
- **Zero loss is not fully proven yet.** It is judged from `ingest_gaps` and from minutes without data. Phase 6 compares events one by one.
- **Posts only.** Likes were measured at about 22–24 million a day and do not fit on the disk ([measurement](docs/results/2026-12-26-phase1-volume-rev.en.md)).

## Cost and access

- Operating cost is capped at **$25/month**. AWS Budgets sends alerts and stops the instance when actual cost reaches the cap.
- AWS and Grafana resources are managed by Terraform, and a person runs every `apply`.
- GitHub Actions deploys each merge to `main` through OIDC, with no long-lived AWS keys ([ADR-014](docs/adr/014-deploy-actions-ssm-ecr.en.md)).

## Roadmap

| Phase | Goal | Status |
|---|---|---|
| 0 | Design decisions, Terraform base, CI | Done |
| 1 | Ingestion pipeline, tested on kind in CI | Done ([test](docs/results/2026-12-19-phase1-kind-e2e.en.md)) |
| 2 | Running 24/7 on AWS | Done |
| 3 | Metrics, SLOs, alerts | Done |
| 4 | Partitions, indexes, bulk loading | Deployed. Production checks on January 1 and 5 |
| 5 | Failover and point-in-time recovery | Done ([results](docs/results/2027-01-02-phase5-failover-pitr.en.md)) |
| 6 | Fault injection with event-by-event loss checks | In progress. Each fault runs 10 times in CI ([results](docs/results/)) |
| 7 | Load test and measured cost | Not started |

## Repository

| Path | Contents |
|---|---|
| `producer/`, `consumer/`, `common/` | Python 3.12 services |
| `db/migrations/` | Hand-written SQL migrations |
| `deploy/` | Kubernetes manifests for kind (CI) and k3s (production) |
| `infra/terraform/` | AWS, Grafana, and the temporary restore server |
| `chaos/`, `meter/` | Failover and restore scripts, volume measurements |
| `docs/` | [Decisions](docs/adr/README.md), [results](docs/results/), [runbooks](docs/runbooks/) |

To run the tests, start PostgreSQL 19 first. The database tests need it.

```
docker run -d --name bluesky-test -e POSTGRES_PASSWORD=test -p 5432:5432 postgres:19
pip install -r requirements-dev.txt
TEST_DATABASE_URL=postgresql://postgres:test@localhost:5432/postgres pytest
```

## Related projects

- [gh-archive-lakehouse](https://github.com/jiminRolandSong/gh-archive-lakehouse): batch lakehouse and query-engine cost comparison.
- [yelp-streaming-pipeline](https://github.com/jiminRolandSong/yelp-streaming-pipeline): the earlier project this one replaces.
