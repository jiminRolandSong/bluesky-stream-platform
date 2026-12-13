# ADR-012: Versions = PostgreSQL 19 · CloudNativePG 1.31 · Kafka 4.x KRaft · OpenTelemetry, language = Python 3.12

[한국어](012-versions-language.md) · English

- Status: Accepted (2026-12-13, PR #3)

## Decision
| Area | Choice | How it is pinned |
|---|---|---|
| PostgreSQL | **19** (released 2026-11-19) | CNPG image tag pinned to the minor version (`19.x-system-trixie`) |
| PostgreSQL operator | **CloudNativePG 1.31** (released 2026-12-10, PostgreSQL 19 by default) | Helm chart version pinned |
| Backups | **Barman Cloud plugin (CNPG-I)** | Built-in Barman Cloud ends with 1.31 and is removed in 1.32, so use the plugin from the start |
| Message broker | **Apache Kafka 4.x, KRaft mode** | Image tag pinned. The exact broker implementation and durability settings are ADR-013 in Phase 1 |
| K8s | **k3s** stable channel | Version pinned in the install script |
| Observability | **OpenTelemetry SDK + Collector** → Prometheus-compatible backend (Grafana Cloud) | Collector image tag pinned |
| Language | **Python 3.12** | Dependencies: `websockets` (Jetstream), `confluent-kafka` (librdkafka, idempotent producer), `psycopg` 3, `opentelemetry-sdk`. No ORM |
| IaC | **Terraform 1.17**, AWS provider 6.x | `required_version >= 1.10`, CI uses 1.17.2 |

## Options considered
| Area | Alternative | Why rejected |
|---|---|---|
| PostgreSQL | 18 | 19's `REPACK (CONCURRENTLY)`, auto-scaling AIO workers, `pg_stat_autovacuum_scores`/`pg_stat_lock` and `EXPLAIN (IO)` match this project's operating themes directly. CNPG 1.31 supports 19 by default |
| Broker | Redpanda | Lighter (no JVM), but Apache Kafka is the industry standard and since 4.0 is KRaft-only, which simplifies it. Re-compared in ADR-013 if memory runs short |
| Operator | Strimzi (Kafka) | The CNCF standard tool, but the operator itself runs on the JVM, a burden on a 4GB node. Decided in ADR-013 |
| Observability | Prometheus SDK only | In the 2026 OTel–Prometheus survey, OTel SDKs lead application instrumentation at 65%, and 69% of platform/SRE teams use Prometheus-compatible backends. This gets a vendor-neutral standard for instrumentation and PromQL for queries |
| Language | Go | Strong on performance and the K8s ecosystem, but Python is easier for the reviewer to explain line by line and matches the previous projects |
| Kafka client | `kafka-python`, `aiokafka` | `confluent-kafka` (librdkafka) has the most mature idempotent producer and delivery callbacks |

## Rationale
1. Using the latest stable releases as of 2026-12 makes this "a case of using just-released features under real load" (for a 2027 résumé).
2. Pinned versions make fault-injection results reproducible. Result documents record the actual versions.

## Costs
- PostgreSQL 19 is newly released, so minor patches may be frequent. Upgrades go through CNPG rolling updates and are recorded in results.

## Conditions for revisiting
- A bug affecting this project is confirmed in PostgreSQL 19 or CNPG 1.31
- Kafka memory exceeds its 1GB budget in Phase 1 (ADR-013)
