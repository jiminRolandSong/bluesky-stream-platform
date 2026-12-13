# ADR-002: Overall design = Kafka 4.x + CloudNativePG/PostgreSQL 19 on single-node k3s, running 24/7

[한국어](002-architecture-k3s-kafka-cnpg.md) · English

- Status: Accepted (2026-12-12; cost cap adjusted to $25 on 2026-12-13)

## Decision
- Run single-node k3s on one EC2 t4g.medium Spot instance (us-east-1) and operate every component as a K8s workload **24/7**.
- Data path: Jetstream v2 → producer → Apache Kafka 4.x (KRaft, 1 broker) → consumer → CloudNativePG 1.31 + PostgreSQL 19 (primary + replica).
- Backups go to S3 through the Barman Cloud plugin; observability goes to Grafana Cloud Free through the OpenTelemetry SDK + Collector.
- Monthly cost cap is **$25**. When actual cost reaches $25, a Budgets action stops the EC2 instance.

## Options considered
| Option | Monthly cost (prices as of 2026-12-12) | Pros | Why rejected |
|---|---|---|---|
| A. Kafka + K8s, cloud only for demos | about $5 | Cheapest | No 24/7 SLO; SLOs become lab numbers |
| B. No Kafka/K8s, straight to PostgreSQL, t4g.small | Spot $11.7 / On-Demand $18.6 | Simplest (about 160 hours); cursor stored in the same transaction as data | Leaves no Kafka/K8s operating experience |
| C. Managed (Fargate + RDS) | single-AZ about $25, Multi-AZ about $39 | Low operating burden | AWS handles failover and backups, hiding DBRE skills; no Kafka/K8s |
| D. Always-on single-node k3s | cheapest-AZ Spot about $18.3–19.0 (worst $21.8) | Kafka and K8s run 24/7; consumer lag is an SLO metric | Chosen |
| E. Hybrid (B always on + Kafka/K8s lab) | about $13–14 | Cheap | Two code/deploy paths (about 200 hours); Kafka is left out of the 24/7 SLO |

## Rationale
1. What this project must show is "what happened while it ran 24/7". A cannot do that.
2. Jimin wants Kafka and K8s operating experience (2026-12-12). B and C don't provide it, and E takes Kafka off the always-on path.
3. CloudNativePG handles failover and PITR, so the HA phase is shorter than configuring Patroni by hand. The increase over B is therefore only about 25 hours (about 185 hours total).
4. Versions are the latest stable releases as of 2026-12: PostgreSQL 19 (2026-11-19), CloudNativePG 1.31 (2026-12-10, PostgreSQL 19 by default), Kafka 4.x (ZooKeeper removed, KRaft only). Exact version pins are set in ADR-012.

## Costs
- **Single node:** primary and replica share one failure domain. Node failure is handled as "PITR restore from S3 backups onto a new node" and stated in the README.
- **Memory:** about 3.2GB of 4GB is allocated, as an estimate (OS + k3s 0.6, Kafka 1.0, CNPG operator 0.1, two PostgreSQL instances 1.0, producer + consumer 0.2, OTel Collector 0.3). Measured in Phase 1.
- **Spot is required:** On-Demand totals about $31, over the cap. Spot interruptions are recorded as real incidents.
- **Jetstream is already a 36-hour replay log**, so Kafka is not strictly needed to prevent loss. It is there to decouple ingestion from loading and to treat consumer lag as an operating metric. There are now two position points (cursor, offset), so their order is fixed in ADR-007.

## Conditions for revisiting
- If the forecast monthly cost exceeds $25 for two weeks in a row, consider switching to E (Kafka/K8s in the lab only).
- If Phase 1 measurements exceed 4GB and neither a smaller Kafka heap nor Redpanda fixes it, consider t4g.large or E.
