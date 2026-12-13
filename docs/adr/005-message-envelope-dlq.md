# ADR-005: 메시지 = 정규화한 JSON 봉투, 검증 = 손으로 쓴 함수, 실패 = DLQ

한국어 · [English](005-message-envelope-dlq.en.md)

- 상태: 승인 (2026-12-13, PR #2)

## 결정
- producer는 Jetstream 원본을 그대로 넣지 않고 아래 **봉투(envelope)**로 바꿔 Kafka에 넣는다. 값은 JSON, 키는 ADR-006을 따른다.

| 필드 | 타입 | 설명 |
|---|---|---|
| `kind` | text | `commit` 또는 `account` |
| `did` | text | 계정 DID |
| `collection`, `rkey`, `operation` | text | commit일 때만. operation은 create / update / delete |
| `uri` | text | `at://{did}/{collection}/{rkey}` (commit일 때) |
| `rev`, `cid` | text | commit의 저장소 리비전(TID)과 레코드 CID. delete는 cid 없음 |
| `record` | object | create·update의 레코드 본문. delete는 null |
| `source_seq` | bigint | Jetstream `seq` (커서·디버깅용) |
| `source_time_us` | bigint | Jetstream 이벤트 시각 |
| `received_at` | text | producer 수신 시각(ISO 8601, 지연 측정용) |
| `schema_version` | int | 봉투 버전, 1부터 |

- 검증은 **표준 라이브러리만 쓴 함수 하나**(`validate_event`)로 한다. 필수 필드, 타입, `operation` 값, `uri` 형식을 확인한다.
- 검증에 실패하면 버리지 않고 `jetstream.dlq`에 {원본 바이트(base64), 실패 사유, `source_seq`, 수신 시각}을 넣는다. consumer 쪽에서 DB가 거부한 메시지(예: 제약 위반)도 같은 DLQ에 원본 topic·partition·offset과 함께 넣는다.

## 검토한 선택지
| 선택지 | 장점 | 탈락 이유 |
|---|---|---|
| 원본 그대로 | producer가 가장 단순 | consumer가 Jetstream 형식을 알아야 하고, 지연 측정 필드를 넣을 곳이 없음 |
| Pydantic | 선언적, 많이 씀 | 의존성 추가. 필드가 10개 남짓이라 함수로 충분 (CLAUDE.md §6 표준 라이브러리 우선) |
| Avro + Schema Registry | 스키마 진화를 보여줄 수 있음 | 레지스트리 운영과 메모리가 추가됨. 4GB 노드와 범위에 비해 큼 |
| 손으로 쓴 검증 함수 + JSON | 리뷰어가 한 줄씩 설명 가능 | 채택 |

## 근거
1. 봉투가 있으면 consumer는 Jetstream 변화와 분리되고, `received_at`으로 end-to-end 지연을 잴 수 있다.
2. 버리지 않고 DLQ에 넣어야 "유실 0"을 주장할 수 있다.

## 대가
- 스키마 진화 도구가 없다. 봉투를 바꾸면 `schema_version`을 올리고 consumer가 두 버전을 읽게 한다.

## 다시 검토할 조건
- 소비자가 둘 이상으로 늘거나 봉투 버전이 세 개 이상이 될 때 (Schema Registry 검토)
