# Bluesky Stream Platform

English · [한국어](README.ko.md)

A real-time pipeline that ingests Bluesky Jetstream events through Kafka into PostgreSQL and runs **24/7**,
built to show operating skills: cursor/offset design for near-exactly-once loading, SLOs and alerts,
PostgreSQL partitioning and indexing, and recorded fault-injection tests.

> Status: **Phase 3 (observability and SLOs)**. The pipeline has run on a k3s node on EC2 since 2026-12-20, deployed by GitHub Actions (ADR-014).
> Phase 3: [SLOs](docs/adr/015-slo-error-budget.en.md), [the first real burn-rate alert](docs/results/2026-12-27-first-alert.en.md), [alert runbook](docs/runbooks/alerts.en.md).
> Phase 2 results: 72-hour runs, [first (failed)](docs/results/2026-12-23-phase2-72h.en.md) and [second (passed)](docs/results/2026-12-26-phase2-72h.en.md). Afterwards, a [9h 38m ingestion outage and its recovery](docs/results/2026-12-27-ingest-outage.en.md).
> Phase 1 results: [kind end-to-end test](docs/results/2026-12-19-phase1-kind-e2e.en.md), [likes volume and rev across regions](docs/results/2026-12-26-phase1-volume-rev.en.md). Decisions: [ADRs](docs/adr/README.md).

## Architecture (planned, ADR-002)

```
Jetstream v2 ──► producer ──► Apache Kafka 4.x (KRaft) ──► consumer ──► PostgreSQL 19 (CloudNativePG, primary + replica)
                    │                                                     └─ Barman Cloud plugin → S3 (PITR)
                    └─► DLQ topic
OpenTelemetry SDK + Collector → Grafana Cloud · single-node k3s on EC2 t4g.medium Spot · Terraform + GitHub OIDC
```

## Constraints

- Operating cost: at most **$25/month**, enforced by AWS Budgets alerts and an action that stops the instance.
- All cloud resources are managed by Terraform; CI reaches AWS through GitHub OIDC with no long-lived keys.

## Related projects

- [gh-archive-lakehouse](https://github.com/jiminRolandSong/gh-archive-lakehouse): batch lakehouse and query-engine cost comparison.
- [yelp-streaming-pipeline](https://github.com/jiminRolandSong/yelp-streaming-pipeline): the earlier project this one replaces.
