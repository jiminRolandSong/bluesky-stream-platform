# ADR-007: 위치 저장 = producer 커서는 Kafka ack 뒤 DB에, consumer offset은 데이터와 같은 DB 트랜잭션에

한국어 · [English](007-positions-commit-order.en.md)

- 상태: 승인 (2026-12-13, PR #2)

## 결정
위치를 관리하는 곳이 두 군데다. 둘 다 **다음 단계가 확실히 받은 뒤에만 전진**한다(CLAUDE.md §4-2).

**producer (Jetstream 커서)**
1. 받은 이벤트를 `seq`와 함께 Kafka에 보낸다(`acks=all`, `enable.idempotence=true`).
2. 아직 ack가 안 온 `seq`들을 집합으로 들고 있다가, ack가 오면 지운다. 파티션이 3개라 ack 순서가 `seq` 순서와 다를 수 있기 때문이다.
3. **안전한 커서 = (아직 ack 안 된 가장 작은 seq) − 1**. 1초마다 이 값을 `ingest_cursor` 테이블에 UPDATE한다.
4. DB에 쓰지 못하면(예: failover 중) 재시도만 하고 수집은 멈추지 않는다. 커서가 뒤처지면 재시작 시 중복이 늘 뿐 유실은 없다.
5. Kafka가 오래 응답하지 않아 보낼 버퍼가 차면 Jetstream 수신을 멈춘다(커서는 그대로).
6. 수신은 초당 500건까지만 한다(정정 2026-12-27). 밀린 이벤트를 consumer보다 훨씬 빨리 받으면 Kafka 보존 상한을 넘어 저장 전에 지워지기 때문이다. 2026-12-27에 이렇게 101,770건이 지워졌다. 다만 10만 건까지는 상한 없이 받는다. 실시간에도 이벤트가 짧게 몰려 저장이 최대 91초 늦어졌기 때문이다. 이 몫은 초당 500건씩 다시 찬다. 대가로 오래 멈춘 뒤 따라잡는 시간이 길어진다.

**consumer (Kafka offset)**
1. 최대 500건 또는 1초 단위로 배치를 만든다.
2. 한 트랜잭션에서: 이벤트 INSERT `ON CONFLICT DO NOTHING RETURNING` → 새로 들어간 행만 롤업 +1 → `consumer_offsets`에 (topic, partition, 다음 offset) UPSERT → **COMMIT**.
3. 시작하거나 파티션을 새로 할당받으면 `consumer_offsets`에서 offset을 읽어 `seek`한다. Kafka 쪽 offset 커밋은 DB 커밋 뒤에 비동기로 하고 **lag 모니터링 용도로만** 쓴다.

## 검토한 선택지
| 선택지 | 장점 | 탈락 이유 |
|---|---|---|
| consumer offset을 Kafka에만 커밋 (DB 커밋 뒤) | 가장 흔한 방식 | async 복제에서 primary가 죽으면 복제 안 된 트랜잭션은 사라지는데 offset은 이미 넘어가 있어 **실제 유실**이 생김. Phase 6에서 일부러 재현할 버그 |
| consumer offset을 DB 같은 트랜잭션에 | 데이터와 offset이 함께 살거나 함께 사라져서, failover 뒤에도 이전 offset부터 다시 읽어 스스로 복구 | 채택 |
| Kafka 트랜잭션(read-process-write) | Kafka 안에서는 정확히 한 번 | 출력이 PostgreSQL이라 Kafka 트랜잭션 범위 밖 |
| producer 커서를 Kafka 압축 토픽에 | producer가 DB에 의존하지 않음 | 시작할 때 토픽 끝까지 읽어야 하고 설명할 것이 늘어남. DB 테이블이 눈으로 확인하기 쉬움 |
| producer 커서를 로컬 파일에 | 가장 단순 | Pod가 다른 노드나 새 볼륨으로 뜨면 사라짐 |

## 근거
1. 데이터와 위치를 같은 트랜잭션에 두면 "데이터는 들어갔는데 위치는 안 넘어감"이나 그 반대가 구조적으로 생기지 않는다.
2. 남는 중복(inclusive 커서, producer 재시작, Kafka 재전송)은 전부 ADR-008의 `(uri, rev)` 유일 제약이 흡수한다.

## 대가
- Kafka 도구(`kafka-consumer-groups`)가 보여주는 offset은 DB보다 조금 뒤처질 수 있다. 진짜 위치는 DB다. 런북에 적는다.
- producer가 DB에 의존한다. DB가 오래 죽으면 커서 저장이 멈추고 재시작 시 재전송 양이 늘어난다.

## 다시 검토할 조건
- 출력 대상이 PostgreSQL 말고 하나 더 생길 때
