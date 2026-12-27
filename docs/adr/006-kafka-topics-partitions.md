# ADR-006: 토픽 = `jetstream.events` + `jetstream.dlq`, 키 = `uri`, 파티션 3, 보존 24시간

한국어 · [English](006-kafka-topics-partitions.en.md)

- 상태: 승인 (2026-12-13, PR #2)

## 결정
| 토픽 | 파티션 | 키 | 보존 | 용도 |
|---|---|---|---|---|
| `jetstream.events` | 3 | commit은 `uri`, account는 `did` | 24시간, 파티션당 1GB 상한 | 정상 이벤트 |
| `jetstream.dlq` | 1 | 없음 | 7일 | 검증·적재 실패 메시지 |

- 브로커가 1대이므로 복제 계수는 1, `min.insync.replicas=1`이다. 브로커 디스크 유실은 Jetstream 36시간 재생으로 복구한다(producer 커서가 Kafka ack 뒤에만 전진하므로).
- 메시지 하나의 최대 크기는 두 토픽 모두 10MiB(`max.message.bytes`)다. 기본값 1MB를 넘는 이벤트 하나 때문에 2026-12-26 수집이 멈춰 추가했다(정정 2026-12-27). 계산 근거는 `common/limits.py`에 있다.
- 토픽은 자동 생성하지 않고(`auto.create.topics.enable=false`) 매니페스트로 만든다.

## 검토한 선택지
| 선택지 | 장점 | 탈락 이유 |
|---|---|---|
| 키 = `did` | 계정 단위 순서 | 봇 계정이 핫 파티션이 됨 |
| 키 = `uri` | 레코드 단위 순서(create → delete)를 지키는 최소 단위, 분산이 고름 | 채택 |
| 키 없음 | 분산 최고 | delete 순서가 깨짐 |
| 컬렉션별 토픽 | 스키마가 깔끔 | 컬렉션이 하나뿐이라 이득이 없음 |
| 파티션 6 | 병렬도 상한이 높음 | consumer는 처음에 1개. 파티션 수는 늘릴 수는 있어도 줄일 수 없으므로 작게 시작 |

## 근거
1. 같은 `uri`의 이벤트는 같은 파티션에 순서대로 들어가므로, 한 consumer가 create를 처리한 뒤 delete를 처리한다.
2. 보존 24시간은 consumer나 DB 장애가 하루 안에 복구된다는 전제다. 그보다 길어지면 offset이 보존 범위를 벗어나므로 알림 대상이다(Phase 3).
3. 3파티션 × 1GB 상한으로 Kafka가 30GB 디스크를 넘지 않는다.

## 대가
- 복제 계수 1이라 Kafka 자체 내구성은 낮다. Jetstream 재생에 기대므로 Kafka 디스크 장애 + 36시간 초과가 겹치면 유실이 생긴다. 이 경우도 `ingest_gaps`에 남는다.

## 다시 검토할 조건
- consumer를 여러 개로 늘려야 할 만큼 lag가 쌓일 때
- 노드를 2대 이상으로 늘릴 때 (복제 계수 재검토)
