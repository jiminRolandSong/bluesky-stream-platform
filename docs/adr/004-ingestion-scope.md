# ADR-004: 수집 범위 = 게시물(`app.bsky.feed.post`) create·delete + 계정 이벤트 기록

한국어 · [English](004-ingestion-scope.en.md)

- 상태: 승인 (2026-12-13, PR #2)

## 결정
- 게시물 컬렉션 `app.bsky.feed.post`의 **create와 delete**를 수집한다. update가 오면 같은 경로로 이벤트로 저장한다(게시물은 보통 수정되지 않지만 버리지 않는다).
- `account`·`identity` 이벤트는 필터와 상관없이 오므로 `account_events` 테이블에 기록만 한다. 계정 삭제에 따라 게시물을 지우는 처리는 범위 밖이다.
- likes·reposts·follows는 수집하지 않는다.

## 검토한 선택지
| 선택지 | 장점 | 탈락 이유 |
|---|---|---|
| posts create만 | 순서 문제가 없음 | delete를 빼면 "같은 레코드의 create → delete 순서" 설계를 보여줄 수 없음 |
| posts create + delete | 순서 보장(Kafka key = uri)과 멱등을 함께 보여줌. 볼륨이 4GB 노드에 맞음 | 채택 |
| posts + likes | 처리량 숫자가 커짐 | likes는 게시물보다 볼륨이 훨씬 커서 30GB 디스크와 4GB 메모리에 맞지 않음. 부하 테스트는 녹화 재생(ADR-021 예정)으로 대신함 |

## 근거
1. 범위는 작게, 깊이는 깊게. delete는 순서·멱등 설계의 깊이를 보여주는 최소 단위다.
2. 공식 문서: 지워질 레코드가 delete보다 먼저 올 수 있고 계정 이벤트는 컬렉션 필터와 상관없이 온다.

## 대가
- 하루 게시물 볼륨은 아직 추정치(수백만 건 규모)다. Phase 1에서 실측해 ADR-009의 파티션 단위와 보존 기간을 확정한다.

## 다시 검토할 조건
- Phase 1 실측 볼륨이 디스크 계획(원본 3일 보존으로 30GB)을 넘을 때
