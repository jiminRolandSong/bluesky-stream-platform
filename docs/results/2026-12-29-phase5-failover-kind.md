# 자동 failover 실험, CI (2026-12-29)

[English](2026-12-29-phase5-failover-kind.en.md)

**결과: 세 가지 방식으로 primary를 바꿨고, 모두 자동으로 복구됐다. 유실은 없었다.** 쓰기는 정상 전환에서 약 4초, 파드 삭제에서 3~18초, DB가 응답만 멈춘 경우에 약 52초 멈췄다.

운영 서버가 아니라 GitHub Actions의 kind 클러스터에서 잰 값이다. DB가 작고 서버가 빨라서, 운영에서는 더 걸릴 수 있다.

## 방법
- 실제 Jetstream을 받는 전체 스택(kind, CloudNativePG 1.31.0, PostgreSQL 19.0, 비동기 복제)에서 돌렸다.
- `chaos/failover.sh`가 primary를 바꾸고, `chaos/probe.py`가 0.2초마다 DB에 한 줄씩 쓴다. 쓰기 답이 끊긴 가장 긴 시간이 쓰기 중단이다.
- 유실은 두 가지로 본다.
  - DB가 "커밋했다"고 답한 줄이 새 primary에 있는가
  - 실험 동안 Kafka를 지나간 이벤트가 모두 DB에 있는가. 분 단위 롤업도 실제 행 수와 비교한다.

| 방식 | 하는 일 | 흉내 내는 상황 |
|---|---|---|
| `switchover` | replica로 넘기라고 오퍼레이터에 요청 | 계획된 작업 |
| `delete` | primary 파드를 삭제 | 파드가 사라짐. PostgreSQL은 종료 신호를 받는다 |
| `freeze` | primary 컨테이너를 얼림 | 연결은 살아 있는데 답이 없음 |

## 결과

| 실행 | 방식 | 쓰기 중단 | 새 primary | replica 복귀 | 커밋한 줄 유실 | 확인한 이벤트 | 빠진 이벤트 | 틀린 롤업 |
|---|---|---|---|---|---|---|---|---|
| 1 | switchover | 4.1초 | 4초 | 9초 | 0 / 179 | 2,168 | 0 | 0 |
| 1 | delete | 3.6초 | 3초 | 8초 | 0 / 175 | 1,964 | 0 | 0 |
| 2 | switchover | 4.3초 | 3초 | 9초 | 0 / 180 | 1,944 | 0 | 0 |
| 2 | delete | 2.8초 | 2초 | 5초 | 0 / 166 | 1,815 | 0 | 0 |
| 2 | freeze | 52.5초 | 51초 | 58초 | 0 / 184 | 4,614 | 0 | 0 |
| 3 | switchover | 4.3초 | 3초 | 9초 | 0 / 180 | 1,902 | 0 | 0 |
| 3 | delete | 18.0초 | 18초 | 22초 | 0 / 174 | 2,451 | 0 | 0 |
| 3 | freeze | 51.4초 | 51초 | 57초 | 0 / 183 | 4,133 | 0 | 0 |

- 새 primary와 replica 복귀는 시작부터 걸린 시간이고, 1초 단위로 쟀다.
- producer와 consumer는 한 번도 재시작하지 않았다. consumer는 끊긴 뒤 2초마다 다시 붙고, DB에 저장된 offset부터 다시 읽었다.
- 실행 1에는 `freeze`가 없다. 실행 1의 로그에서 `delete`의 이름은 `kill`이다.
- 전체 출력: [raw 폴더](2026-12-29-phase5-failover-kind-raw/). 실행 [1](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/52633756355), [2](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/52635369159), [3](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/52637222465)

## 왜 시간이 다른가
차이는 대부분 옛 primary의 임대(Lease)에서 나온다. CloudNativePG는 primary가 둘이 되지 않게, 옛 primary가 임대를 놓거나 임대가 끝날 때까지(기본 15초) 새 primary를 띄우지 않는다. 아래는 걸린 시간을 이 기본값과 맞춰 본 추정이고, 임대 기록을 직접 보지는 않았다.

- **switchover:** 옛 primary가 정상 종료하며 임대를 놓아 기다리지 않았다.
- **delete:** 유예 없이 지워서, 임대를 놓기 전에 죽으면 15초를 기다린다. 두 번은 약 3초, 한 번은 18초였다. **운영에서는 18초 쪽을 기준으로 잡는다.**
- **freeze:**
  1. 약 36초(실행 2): 응답이 없는 컨테이너가 강제 종료되고 consumer의 연결이 끊겼다. Kubernetes가 상태 확인 실패를 여러 번 기다린 시간으로 보인다.
  2. 약 15초: 임대가 끝나고 새 primary가 뜰 때까지.

## 이 실험이 증명하지 않는 것
- **비동기 복제의 유실이 언제나 0은 아니다.** 이번에는 replica가 거의 바로 따라오고 있었다. replica가 뒤처졌을 때 primary를 잃으면 마지막 커밋이 사라질 수 있다. 그때도 offset이 같은 트랜잭션에서 함께 사라져 Kafka에서 다시 읽는다(ADR-007). 이 경우는 Phase 6에서 재현한다.
- **노드가 사라지는 장애는 failover로 막지 못한다.** primary와 replica가 같은 노드에 있다(ADR-002). S3 백업에서 복구하는 PITR이 맡는다.
- 운영 데이터 크기에서의 시간은 아직 재지 않았다.
