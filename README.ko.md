# Bluesky Stream Platform

[English](README.md) · 한국어

Bluesky Jetstream 이벤트를 Kafka를 거쳐 PostgreSQL에 적재하고 **24시간 운영**하는 실시간 파이프라인입니다.
정확히 한 번에 가까운 적재를 위한 커서·offset 설계, SLO와 알림, PostgreSQL 파티셔닝·인덱스,
장애 주입 테스트와 그 기록으로 운영 역량을 보여주는 것이 목표입니다.

> 상태: **Phase 3 (관측과 SLO)**. 2026-12-20부터 EC2 위 k3s 노드에서 파이프라인이 돌고 있고, 배포는 GitHub Actions가 합니다(ADR-014).
> Phase 3: [SLO](docs/adr/015-slo-error-budget.md), [첫 burn-rate 알림 기록](docs/results/2026-12-27-first-alert.md), [알림 대응 런북](docs/runbooks/alerts.md).
> Phase 2 결과: 72시간 운영 [첫 번째(실패)](docs/results/2026-12-23-phase2-72h.md), [두 번째(통과)](docs/results/2026-12-26-phase2-72h.md). 그 뒤 [9시간 38분 수집 중단과 복구 기록](docs/results/2026-12-27-ingest-outage.md).
> Phase 1 결과: [kind 종단 간 테스트](docs/results/2026-12-19-phase1-kind-e2e.md), [likes 양과 지역별 rev 비교](docs/results/2026-12-26-phase1-volume-rev.md). 결정 기록: [ADR 목록](docs/adr/README.md).

## 구조 (예정, ADR-002)

```
Jetstream v2 ──► producer ──► Apache Kafka 4.x (KRaft) ──► consumer ──► PostgreSQL 19 (CloudNativePG, primary + replica)
                    │                                                     └─ Barman Cloud 플러그인 → S3 (PITR)
                    └─► DLQ 토픽
OpenTelemetry SDK + Collector → Grafana Cloud · EC2 t4g.medium Spot 위 k3s 단일 노드 · Terraform + GitHub OIDC
```

## 제약

- 운영비: **월 $25 이하**. AWS Budgets 알림과 인스턴스를 멈추는 액션으로 강제합니다.
- 클라우드 리소스는 전부 Terraform으로 관리하고, CI는 장기 키 없이 GitHub OIDC로 AWS에 접근합니다.

## 관련 프로젝트

- [gh-archive-lakehouse](https://github.com/jiminRolandSong/gh-archive-lakehouse): 배치 레이크하우스와 쿼리 엔진 비용 비교
- [yelp-streaming-pipeline](https://github.com/jiminRolandSong/yelp-streaming-pipeline): 이 프로젝트가 대체하는 이전 프로젝트
