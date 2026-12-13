# ADR-012: 버전 = PostgreSQL 19 · CloudNativePG 1.31 · Kafka 4.x KRaft · OpenTelemetry, 언어 = Python 3.12

한국어 · [English](012-versions-language.en.md)

- 상태: 승인 (2026-12-13, PR #3)

## 결정
| 영역 | 선택 | 고정 방식 |
|---|---|---|
| PostgreSQL | **19** (2026-11-19 출시) | CNPG 이미지 태그를 마이너까지 고정 (`19.x-system-trixie`) |
| PostgreSQL 오퍼레이터 | **CloudNativePG 1.31** (2026-12-10 출시, PostgreSQL 19 기본) | Helm 차트 버전 고정 |
| 백업 | **Barman Cloud 플러그인 (CNPG-I)** | 내장 Barman Cloud는 1.31이 마지막이고 1.32에서 제거되므로 처음부터 플러그인 |
| 메시지 브로커 | **Apache Kafka 4.x, KRaft 모드** | 이미지 태그 고정. 구체적인 브로커 구현과 내구성 설정은 Phase 1의 ADR-013 |
| K8s | **k3s** 안정 채널 | 설치 스크립트에 버전 고정 |
| 관측 | **OpenTelemetry SDK + Collector** → Prometheus 호환 백엔드(Grafana Cloud) | Collector 이미지 태그 고정 |
| 언어 | **Python 3.12** | 의존성: `websockets`(Jetstream), `confluent-kafka`(librdkafka, idempotent producer), `psycopg` 3, `opentelemetry-sdk`. ORM 없음 |
| IaC | **Terraform 1.17**, AWS provider 6.x | `required_version >= 1.10`, CI는 1.17.2 |

## 검토한 선택지
| 영역 | 대안 | 탈락 이유 |
|---|---|---|
| PostgreSQL | 18 | 19의 `REPACK (CONCURRENTLY)`, 자동 확장 AIO 워커, `pg_stat_autovacuum_scores`·`pg_stat_lock`, `EXPLAIN (IO)`가 이 프로젝트의 운영 주제와 바로 맞음. CNPG 1.31이 19를 기본으로 지원 |
| 브로커 | Redpanda | JVM이 없어 가볍지만 Apache Kafka가 업계 표준이고 4.0부터 KRaft만 남아 구조가 단순해짐. 메모리가 모자라면 ADR-013에서 다시 비교 |
| 오퍼레이터 | Strimzi(Kafka) | CNCF 표준 도구지만 오퍼레이터 자체가 JVM이라 4GB 노드에 부담. ADR-013에서 판단 |
| 관측 | Prometheus SDK만 | 2026 OTel–Prometheus 설문에서 앱 계측은 OTel SDK가 65%로 1위, 플랫폼·SRE 팀의 69%가 Prometheus 호환 백엔드. 계측은 벤더 중립 표준, 질의는 PromQL로 둘 다 얻음 |
| 언어 | Go | 성능·K8s 생태계 장점이 있지만 리뷰어가 한 줄씩 설명하기에는 Python이 낫고 이전 프로젝트와 일관됨 |
| Kafka 클라이언트 | `kafka-python`, `aiokafka` | idempotent producer와 전달 콜백이 librdkafka 기반 `confluent-kafka`가 가장 성숙 |

## 근거
1. 2026-12 기준 최신 안정판을 쓰면 "출시 직후 기능을 실제 부하로 써 본 사례"가 된다(2027년 이력서 기준).
2. 버전을 고정해야 장애 주입 결과를 재현할 수 있다. 결과 문서에 실제 버전을 기록한다.

## 대가
- PostgreSQL 19는 출시 직후라 마이너 패치가 잦을 수 있다. 업그레이드는 CNPG 롤링 업데이트로 하고 결과에 기록한다.

## 다시 검토할 조건
- PostgreSQL 19 또는 CNPG 1.31에서 이 프로젝트에 영향을 주는 버그가 확인될 때
- Phase 1에서 Kafka 메모리가 예산(1GB)을 넘을 때 (ADR-013)
