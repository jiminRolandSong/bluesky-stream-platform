# Bluesky Stream Platform

[English](README.md) · 한국어

Bluesky에 새로 올라오는 모든 게시물을 Jetstream에서 받아 Kafka를 거쳐 PostgreSQL에 저장하는 실시간 파이프라인입니다. 2026-12-20부터 **24시간** 돌고 있습니다.
중심은 운영입니다. 연결이 끊겨도 유실과 중복 없이 이어받기, SLO와 알림, PostgreSQL 설계, 그리고 무엇이 고장 났는지 숨기지 않은 기록을 다룹니다.

> **상태 (2027-01-02):** Phase 0~3은 끝났습니다. Phase 4(DB 설계)는 배포했고 1월 초 운영 서버 확인 2건이 남았습니다. Phase 5(failover와 특정 시점 복구)는 운영 서버 측정까지 마쳤습니다. [진행 상황](#진행-상황)을 보세요.

**[실시간 대시보드 (Grafana)](https://orangehallway460.grafana.net/public-dashboards/2f99996e32f5510f98fc7791b678525b)**: 운영 서버의 수집량, 저장 지연, Kafka lag, 디스크 사용량을 볼 수 있습니다.

## 구조

```
Jetstream v2 ──► producer ──► Apache Kafka 4.x (KRaft) ──► consumer ──► PostgreSQL 19 (CloudNativePG, primary + replica)
                    │                                                     └─ Barman Cloud 플러그인 → S3 (백업 + WAL)
                    └─► DLQ 토픽
OpenTelemetry SDK + Collector → Grafana Cloud · EC2 t4g.medium Spot 위 k3s 단일 노드 · Terraform + GitHub OIDC
```

- **재시작해도 유실이 없게.** producer는 Kafka가 ack한 뒤에만 Jetstream 커서를 저장합니다. consumer는 Kafka offset을 데이터와 같은 DB 트랜잭션에 저장합니다([ADR-007](docs/adr/007-positions-commit-order.md)).
- **중복이 없게.** 같은 이벤트를 두 번 읽어도 결과가 같습니다. 기본 키가 중복을 막고, 분 단위 롤업은 새로 들어간 행만 셉니다([ADR-008](docs/adr/008-table-model-idempotency.md)).
- **유실은 숨기지 않고 기록.** 검증에 실패한 메시지는 DLQ 토픽으로 보냅니다. 감지된 빈 구간은 `ingest_gaps` 테이블에 남고 알림이 울립니다.
- **1시간 단위 파티션, 3일 보존.** 오래된 데이터는 행마다 지우지 않고 파티션째 DROP합니다([ADR-009](docs/adr/009-partitioning-retention.md)).

설계 결정 16개와 버린 대안은 [ADR 목록](docs/adr/README.md)에 있습니다.

## 지금까지의 결과

| 무엇 | 결과 | 기록 |
|---|---|---|
| 첫 번째 72시간 운영 | **실패.** consumer가 메모리 부족으로 994번 죽었고, 저장된 게시물이 있는 분은 약 10%뿐 | [2026-12-23](docs/results/2026-12-23-phase2-72h.md) |
| 두 번째 72시간 운영 | **통과.** Spot 회수 9번을 모두 자동 복구. 4,320분 전부에 데이터가 있고 새로 기록된 유실 없음 | [2026-12-26](docs/results/2026-12-26-phase2-72h.md) |
| 실제 장애 | 너무 큰 메시지 하나 때문에 수집이 9시간 38분 중단. 복구 중 101,770건이 저장 전에 Kafka에서 지워졌고, 모두 다시 받음 | [2026-12-27](docs/results/2026-12-27-ingest-outage.md) |
| 첫 실제 알림 | 실제 지연에 burn-rate 알림이 울렸고 메일은 약 1분 안에 도착 | [2026-12-27](docs/results/2026-12-27-first-alert.md) |
| 자동 failover (CI에서만) | 쓰기 중단은 primary 파드를 지웠을 때 3~18초, 얼렸을 때 약 52초. 유실된 이벤트 없음 | [2026-12-29](docs/results/2026-12-29-phase5-failover-kind.md) |
| 자동 failover (운영) | 쓰기 중단은 정상 전환에서 7.0초, primary 파드를 지웠을 때 22.8초. 유실된 이벤트 없음 | [2027-01-02](docs/results/2027-01-02-phase5-failover-pitr.md) |
| 빈 서버에서 S3 백업으로 복구 | 23분 29초 만에 DB 복구. 비교한 4개 시간대가 모두 운영과 일치 | [2027-01-02](docs/results/2027-01-02-phase5-failover-pitr.md) |
| 파티션 DROP과 행 DELETE 비교 (로컬) | 하루치를 지울 때 WAL이 `DROP`은 2.5MB, `DELETE` + `VACUUM`은 367~418MB | [2026-12-29](docs/results/2026-12-29-phase4-drop-delete-repack.md) |
| 인덱스 비교 (로컬) | 대표 쿼리 5개 중 4개는 기본 키와 파티션으로 충분해서 인덱스를 추가하지 않음 | [2026-12-29](docs/results/2026-12-29-phase4-index.md) |

"CI에서만"과 "로컬" 결과는 운영 서버에서 잰 값이 아닙니다. 다른 측정은 [`docs/results/`](docs/results/)에 있습니다.

## SLO

최근 28일을 기준으로 잽니다([ADR-015](docs/adr/015-slo-error-budget.md)). 2026-12-27부터 지표를 모으기 시작해서 28일 값은 아직 없습니다.

| SLO | 목표 | 12-28 12:00 UTC까지 24시간 |
|---|---|---|
| 새 게시물이 30초 안에 저장된 비율 | 97% | 99.87% |
| 수집이 돌아간 분의 비율 | 97% | 99.79% |
| 기록된 유실 | 0 | 0 |

97%는 일부러 낮게 잡은 목표입니다. 월 $25 상한 안에서 Spot 노드 한 대가 약속할 수 있는 수준이고, Spot 회수로 멈춘 시간도 실패로 셉니다.
Grafana 알림 8개가 메일로 오고, 알림마다 할 일이 [알림 대응 런북](docs/runbooks/alerts.md)에 있습니다.

## 알려진 한계

- **노드가 한 대입니다.** primary와 replica가 같은 서버에 있어서 서버를 잃으면 failover로 복구할 수 없습니다. 그때는 S3 백업에서 DB를 복구하며, 한 번 리허설했습니다([런북](docs/runbooks/pitr-rehearsal.md)). Kafka 디스크를 잃었을 때의 복구는 CI에서 10번 시험했습니다([결과](docs/results/2027-01-02-phase6-kafka-lost.md)). 다만 새 서버에서 둘을 이어서 해 본 적은 없습니다.
- **유실 0은 아직 완전히 증명되지 않았습니다.** 지금은 `ingest_gaps`와 데이터가 없는 분으로 판단합니다. 이벤트를 하나씩 대조하는 검증은 Phase 6에서 합니다.
- **게시물만 받습니다.** likes는 하루 약 2,200만~2,400만 건으로 측정됐고 디스크에 맞지 않습니다([측정](docs/results/2026-12-26-phase1-volume-rev.md)).

## 비용과 접근 권한

- 운영비 상한은 **월 $25**입니다. AWS Budgets가 알림을 보내고, 실제 비용이 상한에 닿으면 인스턴스를 멈춥니다.
- AWS와 Grafana 리소스는 Terraform으로 관리하고, `apply`는 항상 사람이 실행합니다.
- `main`에 머지할 때마다 GitHub Actions가 장기 AWS 키 없이 OIDC로 배포합니다([ADR-014](docs/adr/014-deploy-actions-ssm-ecr.md)).

## 진행 상황

| Phase | 목표 | 상태 |
|---|---|---|
| 0 | 설계 결정, Terraform 기반, CI | 완료 |
| 1 | 수집 파이프라인, CI의 kind에서 시험 | 완료 ([시험 결과](docs/results/2026-12-19-phase1-kind-e2e.md)) |
| 2 | AWS에서 24시간 운영 | 완료 |
| 3 | 지표, SLO, 알림 | 완료 |
| 4 | 파티션, 인덱스, 대량 저장 | 배포 완료. 1월 1일과 5일에 운영 서버 확인 |
| 5 | failover와 특정 시점 복구 | 완료 ([결과](docs/results/2027-01-02-phase5-failover-pitr.md)) |
| 6 | 장애 주입과 이벤트 단위 유실 검증 | 진행 중. 장애마다 CI에서 10번 반복 ([결과](docs/results/)) |
| 7 | 부하 테스트와 비용 실측 | 시작 전 |

## 저장소 구성

| 경로 | 내용 |
|---|---|
| `producer/`, `consumer/`, `common/` | Python 3.12 서비스 |
| `db/migrations/` | 손으로 쓴 SQL 마이그레이션 |
| `deploy/` | kind(CI)와 k3s(운영)용 Kubernetes 매니페스트 |
| `infra/terraform/` | AWS, Grafana, 복구 리허설용 임시 서버 |
| `chaos/`, `meter/` | failover·복구 스크립트, 데이터 양 측정 |
| `docs/` | [설계 결정](docs/adr/README.md), [결과](docs/results/), [런북](docs/runbooks/) |

테스트를 돌리려면 PostgreSQL 19를 먼저 띄웁니다. DB 테스트에 필요합니다.

```
docker run -d --name bluesky-test -e POSTGRES_PASSWORD=test -p 5432:5432 postgres:19
pip install -r requirements-dev.txt
TEST_DATABASE_URL=postgresql://postgres:test@localhost:5432/postgres pytest
```

## 관련 프로젝트

- [gh-archive-lakehouse](https://github.com/jiminRolandSong/gh-archive-lakehouse): 배치 레이크하우스와 쿼리 엔진 비용 비교
- [yelp-streaming-pipeline](https://github.com/jiminRolandSong/yelp-streaming-pipeline): 이 프로젝트가 대체하는 이전 프로젝트
