# ADR-002: 전체 구조 = k3s 단일 노드 위 Kafka 4.x + CloudNativePG/PostgreSQL 19, 24시간 운영

한국어 · [English](002-architecture-k3s-kafka-cnpg.en.md)

- 상태: 승인 (2026-12-12, 예산 상한은 2026-12-13에 $25로 조정)

## 결정
- EC2 t4g.medium Spot 1대(us-east-1)에 k3s 단일 노드를 올리고, 모든 구성 요소를 K8s 워크로드로 **24시간** 운영한다.
- 데이터 경로: Jetstream v2 → producer → Apache Kafka 4.x(KRaft, 브로커 1) → consumer → CloudNativePG 1.31 + PostgreSQL 19(primary + replica).
- 백업은 Barman Cloud 플러그인으로 S3에, 관측은 OpenTelemetry SDK + Collector로 Grafana Cloud Free에 보낸다.
- 운영비 상한은 **월 $25**. 실제 비용이 $25에 닿으면 Budgets 액션이 EC2를 멈춘다.

## 검토한 선택지
| 선택지 | 월 비용 (2026-12-12 단가) | 장점 | 탈락 이유 |
|---|---|---|---|
| A. Kafka + K8s, 데모 때만 클라우드 | 약 $5 | 가장 쌈 | 24시간 SLO가 불가능해 SLO가 실험실 숫자가 됨 |
| B. Kafka·K8s 없이 PostgreSQL 직행, t4g.small | Spot $11.7 / On-Demand $18.6 | 가장 단순(약 160시간), 커서를 데이터와 같은 트랜잭션에 저장 | Kafka·K8s 운영 경험이 남지 않음 |
| C. 관리형(Fargate + RDS) | 단일 AZ 약 $25, Multi-AZ 약 $39 | 운영 부담이 작음 | failover·백업을 AWS가 대신해 DBRE 역량이 드러나지 않음, Kafka·K8s 없음 |
| D. k3s 단일 노드 상시 운영 | 가장 싼 AZ Spot 약 $18.3~19.0 (최악 $21.8) | Kafka·K8s를 24시간 운영, consumer lag가 SLO 지표 | 채택 |
| E. 하이브리드(B 상시 + Kafka·K8s 랩) | 약 $13~14 | 저렴 | 코드·배포 경로가 두 벌(약 200시간), Kafka가 24시간 SLO에서 빠짐 |

## 근거
1. 이 프로젝트가 보여줄 것은 "24시간 운영하며 생긴 일"이다. A는 이것이 불가능하다.
2. Jimin은 Kafka와 K8s 운영 경험을 원한다(2026-12-12). B·C는 이를 충족하지 못하고, E는 Kafka를 상시 경로에서 뺀다.
3. CloudNativePG가 failover·PITR을 맡아 Patroni를 직접 구성하는 것보다 HA 단계가 짧다. 그래서 B 대비 증가분이 약 25시간(총 약 185시간)에 그친다.
4. 버전은 2026-12 기준 최신 안정판이다: PostgreSQL 19(2026-11-19), CloudNativePG 1.31(2026-12-10, PostgreSQL 19 기본), Kafka 4.x(ZooKeeper 제거, KRaft 전용). 세부 버전 고정은 ADR-012에서 한다.

## 대가
- **단일 노드:** primary와 replica가 같은 장애 영역이다. 노드 장애는 "S3 백업에서 새 노드로 PITR 복구"로 다루고 README에 명시한다.
- **메모리:** 4GB에 약 3.2GB를 배분한 추정치다(OS + k3s 0.6, Kafka 1.0, CNPG operator 0.1, PostgreSQL 2개 1.0, producer + consumer 0.2, OTel Collector 0.3). Phase 1에서 실측한다.
- **Spot 필수:** On-Demand는 합계 약 $31로 상한을 넘는다. Spot 회수는 실제 장애로 사건 기록에 남긴다.
- **Jetstream이 이미 36시간 재생 로그라서** Kafka는 유실 방지에 꼭 필요한 것은 아니다. 수집과 적재를 분리하고 consumer lag를 운영 지표로 다루기 위해 둔다. 위치 관리 지점이 두 개(커서, offset)가 되므로 순서를 ADR-007에서 고정한다.

## 다시 검토할 조건
- 2주 연속 예상 월 비용이 $25를 넘으면 E(Kafka·K8s는 랩 전용)로 전환을 검토한다.
- Phase 1 실측에서 메모리가 4GB를 넘고 Kafka 힙 축소나 Redpanda로도 해결되지 않으면 t4g.large 또는 E를 검토한다.
