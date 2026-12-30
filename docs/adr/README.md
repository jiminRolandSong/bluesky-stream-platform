# ADR index

Every design decision in this project, with the options that were rejected and why.
The Korean files are the source; the `.en.md` files are English translations.

이 프로젝트의 설계 결정과 버린 대안, 그 이유입니다. 한국어 파일이 원본이고 `.en.md`는 영어 번역입니다.

| ADR | Decision | Status | English | 한국어 |
|---|---|---|---|---|
| ADR-001 | Working repository = new `bluesky-stream-platform` | Accepted | [English](001-new-repository.en.md) | [한국어](001-new-repository.md) |
| ADR-002 | Kafka 4.x + CloudNativePG/PostgreSQL 19 on single-node k3s, 24/7, $25/month cap | Accepted | [English](002-architecture-k3s-kafka-cnpg.en.md) | [한국어](002-architecture-k3s-kafka-cnpg.md) |
| ADR-003 | Jetstream = v2, pinned to us-east, `seq` cursor, backoff reconnects, gaps beyond 36h recorded | Accepted | [English](003-jetstream-cursor-reconnect.en.md) | [한국어](003-jetstream-cursor-reconnect.md) |
| ADR-004 | Ingestion scope = posts create/delete + record account events | Accepted | [English](004-ingestion-scope.en.md) | [한국어](004-ingestion-scope.md) |
| ADR-005 | Message = normalized JSON envelope, hand-written validation, DLQ | Accepted | [English](005-message-envelope-dlq.en.md) | [한국어](005-message-envelope-dlq.md) |
| ADR-006 | Topics = `jetstream.events` + `jetstream.dlq`, key `uri`, 3 partitions, 24h retention | Accepted | [English](006-kafka-topics-partitions.en.md) | [한국어](006-kafka-topics-partitions.md) |
| ADR-007 | Producer cursor saved after Kafka ack; consumer offset in the same DB transaction | Accepted | [English](007-positions-commit-order.en.md) | [한국어](007-positions-commit-order.md) |
| ADR-008 | Tables = event log + per-minute rollup, idempotency key `(uri, rev)` | Accepted | [English](008-table-model-idempotency.en.md) | [한국어](008-table-model-idempotency.md) |
| ADR-009 | Partitioning = RANGE on `rev_time`, hourly, 3-day retention | Accepted | [English](009-partitioning-retention.en.md) | [한국어](009-partitioning-retention.md) |
| ADR-010 | Compute = single-node k3s on EC2 t4g.medium Spot, cost cap = Budgets alerts + EC2 stop action | Accepted | [English](010-compute-cost-cap.en.md) | [한국어](010-compute-cost-cap.md) |
| ADR-011 | AWS foundation = us-east-1, per-project state bucket, reuse existing OIDC provider, plan-only CI role | Accepted | [English](011-aws-foundation.en.md) | [한국어](011-aws-foundation.md) |
| ADR-012 | Versions = PostgreSQL 19, CloudNativePG 1.31, Kafka 4.x KRaft, OpenTelemetry; Python 3.12 | Accepted | [English](012-versions-language.en.md) | [한국어](012-versions-language.md) |
| ADR-013 | Kafka on K8s = official `apache/kafka` 4.4.0 image as a StatefulSet, no operator, fsync before ack | Accepted | [English](013-kafka-on-k8s-official-image.en.md) | [한국어](013-kafka-on-k8s-official-image.md) |
| ADR-014 | App deploy = GitHub Actions → OIDC deploy role → SSM command applies to k3s; images in ECR via instance role | Accepted | [English](014-deploy-actions-ssm-ecr.en.md) | [한국어](014-deploy-actions-ssm-ecr.md) |
| ADR-015 | SLOs = 97% freshness (30s), 97% ingestion, zero loss over 28 days; burn-rate email alerts | Accepted | [English](015-slo-error-budget.en.md) | [한국어](015-slo-error-budget.md) |
| ADR-016 | Indexes on `post_events` = primary key only; partition pruning and `uri` ranges cover the main queries | Accepted | [English](016-post-events-indexes.en.md) | [한국어](016-post-events-indexes.md) |
| ADR-017 | Fault verification = shadow recorder compared event by event; 10 CI runs + 1 production run per fault | Accepted | [English](017-chaos-verification.en.md) | [한국어](017-chaos-verification.md) |
