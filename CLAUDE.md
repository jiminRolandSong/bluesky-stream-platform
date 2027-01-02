# CLAUDE.md: Bluesky Stream Platform

한국어 · [English](CLAUDE.en.md)

> 이 저장소에서 작업하는 코딩 에이전트를 위한 규칙이다.
> 결정 근거는 `docs/adr/`에 있다. ADR과 충돌하는 작업을 요청받으면 진행하지 말고 충돌 지점을 사람에게 알린다.
> "제안" 상태인 ADR에 기대는 구현은 하지 않는다. 막히면 PR 설명의 "결정 필요" 섹션에 질문을 남기고 멈춘다.

## 1. 프로젝트 목적

Bluesky Jetstream 이벤트를 실시간으로 수집해 Kafka를 거쳐 PostgreSQL에 적재하는 파이프라인을 **24시간 운영**하고,
끊김·재연결·장애 중에도 **유실 0 / 중복 0**임을 SLO 지표와 장애 주입 기록으로 증명한다.

- 주인공은 "운영"이다: 커서·offset 설계, SLO와 알림, PostgreSQL 설계(파티셔닝·인덱스·VACUUM), 장애 주입과 복구 기록.
- 범위 밖: dbt, Airflow, 대시보드 앱, ML, 복잡한 분석 쿼리. 배치·레이크하우스는 이전 프로젝트(gh-archive-lakehouse)가 다룬다.
- 모든 PR은 저장소 소유자가 리뷰하고, 리뷰어가 **코드를 한 줄씩 설명할 수 있어야** 한다. 영리한 코드보다 읽기 쉬운 코드를 쓴다.

## 2. 아키텍처 (ADR-002)

```
Jetstream v2 (wss, us-east, app.bsky.feed.post)
   │  ?cursor=<저장된 seq>  (inclusive → 첫 1건은 항상 중복)
   ▼
producer ── 스키마 검증 실패 ──► topic: jetstream.dlq
   │  acks=all, enable.idempotence=true. Kafka ack 뒤에만 Jetstream 커서 저장
   ▼
Apache Kafka 4.x (KRaft, 브로커 1)
   ▼
consumer  배치 트랜잭션: upsert → 롤업 → offset 저장 → COMMIT
   ▼
CloudNativePG 1.31 + PostgreSQL 19 (primary + replica, async)
   └─ Barman Cloud 플러그인 → S3 (PITR)
관측: OpenTelemetry SDK + Collector → Grafana Cloud Free
실행 환경: EC2 t4g.medium Spot 1대 위 k3s 단일 노드 (us-east-1)
```

## 3. 확정된 설계 (바꾸려면 새 ADR 필요)

- 작업 저장소는 새 저장소 `bluesky-stream-platform`. 이전 `yelp-streaming-pipeline`은 수정하지 않고 README에 링크만 추가한다 (ADR-001)
- 전체 구조 = 안 D: k3s 단일 노드 위 Kafka 4.x + CloudNativePG/PostgreSQL 19, 24시간 운영. 운영비 상한 월 $25 (ADR-002)

- Jetstream v2, us-east 고정, `seq` 커서(inclusive), 백오프 1→60초 재연결, 36시간 초과는 `ingest_gaps` 기록 (ADR-003)
- 수집 범위 = 게시물 create·delete + 계정 이벤트 기록. likes는 실측 결과 디스크에 맞지 않아 제외 (ADR-004)
- 메시지 = 정규화 JSON 봉투, 표준 라이브러리 검증 함수, 실패는 `jetstream.dlq` (ADR-005)
- 토픽 `jetstream.events`(키 `uri`, 파티션 3, 24시간) + `jetstream.dlq`(7일), 복제 계수 1 (ADR-006)
- producer 커서 = ack 안 된 가장 작은 seq − 1을 DB에, consumer offset은 데이터와 같은 DB 트랜잭션에 (ADR-007)
- 테이블 = `post_events` 이벤트 로그 PK `(uri, rev, rev_time)` + 분 단위 롤업(새 행만 +1) (ADR-008)
- `rev_time` RANGE 파티션, 1시간 단위, 3일 보존 후 DROP. 1970년으로 읽히는 행은 전용 파티션에 두고 저장 시각 기준 3일 뒤 DELETE (ADR-009)

- 컴퓨트 = EC2 t4g.medium Spot(가장 싼 AZ, 회수 시 stop) 위 k3s 단일 노드, 데이터 EBS 분리. 상한 = Budgets 알림 + 실제 $25에서 EC2 중지 액션(Phase 2) (ADR-010)
- AWS = us-east-1, 프로젝트 전용 state 버킷 + S3 네이티브 잠금, GitHub OIDC 공급자는 gh-archive-lakehouse 것을 읽기만, CI 역할은 plan 읽기 전용, apply는 사람이 (ADR-011)
- 버전 = PostgreSQL 19, CloudNativePG 1.31, Barman Cloud 플러그인, Apache Kafka 4.x KRaft, OpenTelemetry, Python 3.12, Terraform 1.17 (ADR-012)

- Kafka = 공식 `apache/kafka:4.4.0` 이미지를 StatefulSet 1개(KRaft 결합 모드)로 직접 실행, 오퍼레이터 없음, 토픽은 멱등 Job, `flush.messages=1`로 fsync 뒤 ack (ADR-013)
- 배포 = main push 때 arm64 러너로 빌드한 이미지를 ECR에, OIDC 배포 역할(main 전용)이 SSM 명령으로 k3s에 apply. 노드는 인스턴스 역할로 ECR pull, 장기 비밀값 없음. 예외는 Grafana 쓰기 전용 토큰 하나 (ADR-014)
- SLO(28일) = 새 게시물 97%가 30초 안에 저장, 전체 분의 97%에서 수집, 유실 0. burn-rate 메일 알림, 주 1회 값을 `docs/results/`에 기록 (ADR-015)
- 인덱스 = `post_events`는 기본 키만. 시간 조회는 파티션 프루닝, 계정 조회는 `uri` 범위 조건으로 (ADR-016)
- 장애 검증 = 따로 받은 그림자 기록기와 한 건씩 비교, 장애마다 CI 10번 + 운영 1번(운영은 데이터를 잃을 수 없는 4개와 DB 전환만, 매번 사람이 승인) (ADR-017)

이후 ADR(013~)은 해당 Phase에서 승인되면 이 목록에 한 줄씩 추가한다.

## 4. 불변 규칙 (깨면 안 되는 것)

1. **DB 쓰기는 멱등이어야 한다.** 같은 메시지를 N번 처리해도 결과가 1번 처리와 같아야 한다. 집계(롤업)도 포함한다.
2. **위치는 다음 단계가 확실히 받은 뒤에만 전진한다.** Jetstream 커서는 Kafka ack 뒤, Kafka offset은 같은 DB 트랜잭션 안에서만 저장한다.
3. producer는 `acks=all`, `enable.idempotence=true`. consumer는 `enable.auto.commit=false`.
4. 스키마 검증 실패 메시지는 버리지 않고 DLQ로 보낸다. 원본 + 실패 사유 + 원본 위치를 담는다.
5. 유실은 숨기지 않는다. Jetstream 되감기 한도(36시간)를 넘은 끊김은 `ingest_gaps`에 기록한다.
6. 장애 테스트 결과는 조작·선별하지 않는다. 실패한 실행도 `docs/results/`에 그대로 남긴다.

## 5. 디렉터리 구조 (예정)

```
producer/         Jetstream → Kafka
consumer/         Kafka → PostgreSQL
meter/            Jetstream 양·rev 측정 스크립트 (배포하지 않음)
db/migrations/    손으로 쓴 SQL 마이그레이션 (순번 파일)
deploy/k8s/       k3s·kind 매니페스트 (Kafka, CNPG Cluster, OTel Collector)
infra/terraform/  AWS. bootstrap/(state 버킷), main/(운영 리소스), grafana/(알림·대시보드), restore/(PITR 리허설용 임시 서버)
chaos/            장애 주입 + 유실·중복 검증 스크립트
loadtest/         부하 테스트
docs/adr/         설계 결정 기록
docs/runbooks/    장애 대응 런북
docs/results/     장애·부하 테스트 결과 (원본 로그 + 요약 표)
```

## 6. 코드 규칙

- Python 3.12, 표준 라이브러리 우선. 의존성을 추가하면 PR 설명에 이유를 한 줄 적는다.
- 같은 패턴이 세 번 나오기 전에는 추상화(베이스 클래스, 플러그인, 데코레이터)를 만들지 않는다.
- 함수는 한 가지 일만 한다. 파일이 300줄을 넘으면 분리를 제안한다.
- ORM을 쓰지 않는다. SQL은 손으로 쓰고 `.sql` 파일 또는 `db/migrations/`에 둔다.
- 설정은 환경 변수로 받는다. 비밀값을 커밋하지 않는다.
- 재시도·타임아웃·배치 크기 값은 이름 붙은 상수로 한곳에 둔다.
- 로그는 구조화(JSON). 지표 이름 접두사는 `jetstream_`, `consumer_`.
- 주석은 "무엇"이 아니라 "왜". 순서가 중요한 코드(커밋 순서, 재연결)에는 반드시 이유를 적는다.
- 검사: `ruff check`, `ruff format --check`, `pytest`, `terraform fmt -check`, `terraform validate`.

## 7. PR 규칙

- PR 하나 = 완료 기준 하나 또는 그 일부. 기능 추가와 리팩터링을 섞지 않는다. 코드가 300줄(테스트·문서 제외)을 넘으면 쪼갠다.
- PR 설명은 `.github/pull_request_template.md` 형식: 무엇을 / 왜 / 해당 완료 기준 / 리뷰어가 볼 곳 / 확인 방법 / 결정 필요.
- CI(lint + 테스트, 이후 kind 통합 테스트)가 통과해야 머지한다.

## 8. 비용·클라우드 안전 규칙

- 클라우드 리소스는 Terraform으로만 만든다. 콘솔 수동 생성 금지.
- 비용이 드는 명령(`terraform apply`, 부하 테스트)은 에이전트가 **직접 실행하지 않는다.** 명령을 PR이나 메시지에 적어 사람이 실행한다.
- AWS 계정은 gh-archive-lakehouse와 공유한다. 모든 리소스에 `Project = bluesky-stream-platform` 태그를 붙이고, 다른 프로젝트의 리소스를 수정하지 않는다.
- 월 상한 $25. Budgets 알림(예상 $12, 실제 $20)과 실제 $25 도달 시 EC2 중지 액션을 유지한다.

## 9. 문서 언어

- ADR, 런북, 결과 문서, 이 파일은 **한국어가 원본**이고 영어판을 같은 이름의 `.en.md`로 둔다. README는 `README.md` 영어, `README.ko.md` 한국어.
- 이 중 하나를 고치면 **같은 PR에서 다른 언어판도 함께** 고친다. 숫자는 원본과 같아야 한다.
- 새 ADR은 `docs/adr/README.md` 목록에 한 줄 추가한다.
- ADR 형식: 제목, 상태(제안 / 승인 날짜 / 대체됨), 결정, 검토한 선택지(표), 근거, 대가, 다시 검토할 조건.

## 10. 단계 (Phase)

| Phase | 목표 | 완료 기준 요약 |
|---|---|---|
| 0 | 설계 고정과 기반 | ADR-001~012 승인, Terraform state·OIDC 역할·Budgets 알림 적용, CI |
| 1 | 수집 파이프라인 (CI 안 kind) | 커서·offset 저장 순서, 재연결, DLQ, 같은 배치 2번 처리 테스트, 메모리 실측 |
| 2 | 클라우드 상시 운영 | Terraform EC2·k3s, SSM 접속, OIDC 배포, 백업 1회, 72시간 동안 회수돼도 자동 복구·유실 0, EC2 중지 액션 |
| 3 | 관측과 SLO | OTel 지표, consumer lag, 대시보드, SLO 문서, burn-rate 알림 실제 발생 |
| 4 | DB 설계 심화 | 파티션 자동화·보존, 프루닝 확인, 인덱스 근거, COPY vs executemany, REPACK |
| 5 | HA와 PITR | 자동 failover, PITR 리허설, RPO·RTO 측정 |
| 6 | 장애 주입 | 시나리오 11개 반복, 유실·중복 표, 실패 기록, 런북 |
| 7 | 부하와 마무리 | 최대 처리량·지연 측정, README 한/영, 비용 실측 |
