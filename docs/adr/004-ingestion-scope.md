# ADR-004: 수집 범위 = 게시물(`app.bsky.feed.post`) create·delete + 계정 이벤트 기록

한국어 · [English](004-ingestion-scope.en.md)

- 상태: 승인 (2026-12-13, PR #4). likes 포함 여부는 Phase 1 실측 후 이 ADR을 갱신한다

## 결정
- 게시물 컬렉션 `app.bsky.feed.post`의 **create와 delete**를 수집한다. update가 오면 같은 경로로 이벤트로 저장한다(게시물은 보통 수정되지 않지만 버리지 않는다).
- `account`·`identity` 이벤트는 필터와 상관없이 오므로 `account_events` 테이블에 기록만 한다. 계정 삭제에 따라 게시물을 지우는 처리는 범위 밖이다.
- reposts·follows는 수집하지 않는다.
- **likes(`app.bsky.feed.like`)는 Phase 1 실측 후 결정한다.** 그때까지는 수집하지 않는다.
  - Phase 1에서 posts와 likes의 이벤트 수·바이트를 1~2일 측정한다(수집만 하고 DB에는 넣지 않는 측정 스크립트).
  - 측정값으로 계산한 디스크 사용량이 계획(데이터 EBS 30GB) 안이면 likes를 넣는다. 이때 원본은 6~12시간만 보존하고, 게시물별·분별 집계만 오래 보존한다.
  - 계획을 넘으면 likes는 계속 제외한다.

## 검토한 선택지
| 선택지 | 장점 | 탈락 이유 |
|---|---|---|
| posts create만 | 순서 문제가 없음 | delete를 빼면 "같은 레코드의 create → delete 순서" 설계를 보여줄 수 없음 |
| posts create + delete | 순서 보장(Kafka key = uri)과 멱등을 함께 보여줌. 볼륨이 4GB 노드에 맞음 | 채택 |
| posts + likes 지금 확정 | 처리량 숫자가 커지고 "분당 좋아요" 같은 결과가 생김 | likes 볼륨이 게시물의 몇 배라는 판단이 실측이 아닌 추정이라, 30GB 디스크·4GB 메모리에 맞는지 아직 모름 |
| likes 영구 제외 | 가장 단순함 | 추정만으로 큰 스트림을 다룰 기회를 버림 |
| **likes는 Phase 1 실측 후 결정** | 추정 대신 숫자로 정함 | 채택 (위 posts create + delete와 함께) |

## 근거
1. 범위는 작게, 깊이는 깊게. delete는 순서·멱등 설계의 깊이를 보여주는 최소 단위다.
2. 공식 문서: 지워질 레코드가 delete보다 먼저 올 수 있고 계정 이벤트는 컬렉션 필터와 상관없이 온다.

## 대가
- likes 결정이 Phase 1까지 미뤄진다. Phase 1의 측정 결과는 `docs/results/`에 남긴다.
- 하루 게시물 볼륨은 아직 추정치(수백만 건 규모)다. Phase 1에서 실측해 ADR-009의 파티션 단위와 보존 기간을 확정한다.

## 다시 검토할 조건
- Phase 1 likes·posts 볼륨 측정이 끝났을 때 (likes 포함 여부 확정)
- Phase 1 실측 볼륨이 디스크 계획(원본 3일 보존으로 30GB)을 넘을 때
