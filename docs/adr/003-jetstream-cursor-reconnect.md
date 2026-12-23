# ADR-003: Jetstream = v2, us-east 고정, `seq` 커서, 지수 백오프 재연결, 36시간 초과는 gap 기록

한국어 · [English](003-jetstream-cursor-reconnect.en.md)

- 상태: 승인 (2026-12-13, PR #2)

## 결정
- **엔드포인트:** Jetstream v2 `wss://jetstream.us-east.bsky.network`에 고정한다. EC2와 같은 us-east 지역이다.
- **필터:** `collections=app.bsky.feed.post`. 컬렉션 필터는 commit 이벤트에만 걸리고 `account`·`identity` 이벤트는 그대로 온다(ADR-004에서 처리 범위를 정함).
- **커서:** 이벤트의 `seq`를 커서로 쓴다. 재연결할 때 `?cursor=<마지막으로 Kafka ack까지 끝난 seq>`를 붙인다. 커서는 inclusive라서 그 이벤트가 한 번 더 오고, 이 중복은 DB의 유일 제약이 흡수한다.
- **재연결:** 끊기면 1초에서 시작해 2배씩, 최대 60초까지 늘리고 ±20% 지터를 준다. 연결이 60초 이상 유지되면 대기 시간을 1초로 되돌린다.
- **되감기 한도 초과:** 커서가 36시간 lookback보다 오래되면 서버가 연결을 끊지 않고 `info` 메시지(`name: OutdatedCursor`)를 보낸 뒤 보관된 가장 오래된 이벤트부터 보낸다. 그 뒤 첫 이벤트의 `seq`가 새 하한(floor)이다. 이때 `ingest_gaps`에 (마지막 커서, 새 하한, 감지 시각)을 기록하고 그대로 이어 받는다. 유실을 숨기지 않는다.
- **엔드포인트 전환(us-west):** `seq`는 인스턴스마다 다르다. 전환은 사람이 결정하고, 마지막 이벤트의 `time_us`에서 10초를 뺀 값을 커서로 준다(라이브 tail은 마이크로초 타임스탬프 커서를 가장 가까운 `seq`로 바꿔 준다). 겹친 10초의 중복은 DB가 흡수한다.

## 검토한 선택지
| 선택지 | 장점 | 탈락 이유 |
|---|---|---|
| v1 + `time_us` 몇 초 되감기 | 자료가 많음 | legacy. `time_us`가 인스턴스마다 달라 되감기 폭을 추측해야 함 |
| v2 + `seq` 커서 | 단조 증가, inclusive라 경계가 명확, 36시간 초과를 OutdatedCursor로 알려 줌 | 채택 |
| us-east·us-west 자동 전환 | 가용성이 높음 | `seq`가 호환되지 않아 자동 전환 로직이 복잡하고 설명하기 어려움. 장애 주입 시나리오로 수동 전환만 다룸 |

## 근거
1. 공식 문서: v2가 새 프로젝트 권장, `seq` 커서는 inclusive, 전달은 at-least-once, 라이브 소켓 lookback은 Bluesky 호스트 기준 36시간(2026-12 확인).
2. OutdatedCursor + 새 하한 덕분에 "조용한 유실"이 생기지 않는다. 유실을 측정 가능한 사건으로 만들 수 있다.

## 대가
- us-east 장애 때는 자동으로 넘어가지 않는다. 수집 가용성 SLO에 그대로 반영된다.

## 정정
- 2026-12-23: 처음에는 한도 초과를 "HTTP 400 + 새 하한"으로 적었으나, Phase 1 구현 중 실제 서버는 `info` 메시지 `OutdatedCursor`로 알린다는 것을 확인해 문구만 고쳤다(`producer/ingest.py`). 결정(기록하고 재개, 유실을 숨기지 않음)은 그대로다.

## 다시 검토할 조건
- Jetstream v2의 커서·lookback 동작이 바뀔 때
- us-east 장애가 한 달에 두 번 이상 SLO를 소진할 때
