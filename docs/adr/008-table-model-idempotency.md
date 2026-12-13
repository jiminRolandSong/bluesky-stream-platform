# ADR-008: 테이블 = 이벤트 로그 + 분 단위 롤업, 멱등 키 = `(uri, rev)`

한국어 · [English](008-table-model-idempotency.en.md)

- 상태: 승인 (2026-12-13, PR #2)

## 결정
| 테이블 | 키 | 내용 |
|---|---|---|
| `post_events` | PK `(uri, rev, rev_time)` | 게시물 create·update·delete 이벤트 1건 = 1행. `rev_time`은 `rev`(TID)에서 뽑은 시각이고 파티션 키(ADR-009) |
| `post_counts_minute` | PK `(minute, operation)` | 분당 이벤트 수. **새로 INSERT된 행만** +1 |
| `account_events` | PK `(did, source_time_us)` | 계정·identity 이벤트 기록 (ADR-004) |
| `ingest_cursor` | PK `(source)` | producer의 Jetstream 커서 (ADR-007) |
| `consumer_offsets` | PK `(topic, partition)` | consumer의 다음 offset (ADR-007) |
| `ingest_gaps` | PK `(detected_at)` | 36시간 초과로 건너뛴 구간 (ADR-003) |

- 게시물 본문은 `post_events.record`(jsonb)에 원본 그대로 두고, 자주 쓰는 `created_at`, `langs`, 해시태그는 컬럼으로 뽑는다.
- 레코드의 현재 상태 테이블(`posts`, uri PK)은 만들지 않는다. 필요하면 이벤트 로그에서 만든다.

## 검토한 선택지
| 선택지 | 장점 | 탈락 이유 |
|---|---|---|
| 멱등 키 = `uri` | 상태 테이블에 맞음 | 같은 레코드의 create와 delete가 하나로 합쳐져 이벤트 로그가 안 됨 |
| 멱등 키 = `uri + rev` | 이벤트 단위로 유일. `rev`는 PDS가 발급해서 어느 Jetstream 인스턴스에서 받아도 같음 | 채택 |
| 멱등 키 = `seq` | 단조 증가 | 인스턴스마다 달라서 엔드포인트를 바꾸면 중복이 통과함 |
| 상태 테이블도 함께 | 최신 상태 조회가 빠름 | 쓰기가 2배, 순서가 뒤바뀐 이벤트 처리(`rev` 비교 upsert)가 추가됨. 범위 밖 |
| 롤업 대신 MV + `REFRESH CONCURRENTLY` | 정확하고 단순 | 신선도가 떨어지고 새로 고칠 때마다 전체를 읽음 |

## 근거
1. 파티션 테이블의 PK에는 파티션 키가 들어가야 한다. 파티션 키를 `rev`에서 뽑으면 PK에 `rev_time`을 넣어도 유일성이 `(uri, rev)`와 같아서 멱등이 깨지지 않는다.
2. `ingested_at` 같은 수신 시각으로 파티션하면 재처리 때 값이 바뀌어 중복이 다른 파티션으로 통과한다. 이 함정을 피한다.
3. 롤업은 `RETURNING`으로 실제 INSERT된 행만 세므로 재처리해도 두 번 세지 않는다(CLAUDE.md §4-1).

## 대가
- "`rev`는 같은 커밋이면 어느 인스턴스에서든 같다"는 가정에 기댄다. Phase 1에서 us-east·us-west를 동시에 받아 비교해 검증한다.

## 다시 검토할 조건
- 위 가정이 깨질 때 (멱등 키를 `uri + cid` 등으로 재검토)
