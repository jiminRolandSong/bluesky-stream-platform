# Phase 1 kind 통합 테스트와 메모리 실측 (2026-12-19)

[English](2026-12-19-phase1-kind-e2e.en.md)

GitHub Actions 러너(ubuntu, 메모리 16GB) 위 kind 클러스터 1노드에서 전체 스택을 띄우고,
실제 Jetstream(us-east, `app.bsky.feed.post`)을 약 2분 받은 결과다.
실패한 실행도 그대로 남긴다 (CLAUDE.md §4-6).

## 실행 기록

| 실행 | 결과 | 요약 |
|---|---|---|
| [50514226331](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/50514226331) | 실패 | 연결은 됐지만 180초 동안 `post_events` 0행. 원인: v2 프레임은 `{"$type": "message", "payload": {"$type": "...#commit"}}`인데 바깥 `$type`을 읽어 모든 이벤트를 "저장 안 함"으로 건너뜀 |
| [50515120457](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/50515120457) | 통과 | `producer/envelope.py`의 `event_type()`이 payload 안 `$type`을 읽도록 고친 뒤 |
| [50515890006](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/50515890006) | 통과 | DLQ 사유 출력 추가 |

## 들어온 데이터 (검사 시점)

| 실행 | post create | post delete | post update | identity | account | 롤업 합 = 이벤트 수 | DLQ(앱) |
|---|---|---|---|---|---|---|---|
| 50515120457 | 142 | 7 | 1 | 114 | 0 | 예 | 0 |
| 50515890006 | 135 | 7 | 0 | 118 | 2 | 예 | 0 |

- `jetstream.dlq`의 offset 3은 `deploy/k8s/kafka/verify.sh`가 쓰는 시험 메시지다. 앱(producer·consumer)이 보낸 DLQ는 0건이다.
- `collections`로 게시물만 골라도 identity·account 이벤트는 함께 온다. ADR-004대로 `account_events`에 기록한다.

## 메모리 (MiB, cgroup `memory.current`, 수집 시작 약 2분 뒤)

| 파드 | 50515120457 | 50515890006 | ADR-002 예산 |
|---|---|---|---|
| kafka-0 | 445 | 443 | 1024 (limit 1Gi) |
| pg-1 (primary) | 114 | 134 | PostgreSQL 합 1024 |
| pg-2 (replica) | 83 | 105 | (위와 합산) |
| producer | 32 | 32 | 128 (limit) |
| consumer | 27 | 27 | 128 (limit) |
| 앱 파드 합 | 701 | 741 | |
| kind 노드 전체 (docker stats) | 1,566 (1.566GiB) | 1,545 (1.545GiB) | t4g.medium 4GiB |

노드 전체에는 K8s 컨트롤 플레인과 CloudNativePG 오퍼레이터가 포함된다.
2분 수집이라 PostgreSQL 캐시가 아직 차는 중이다. 72시간 값은 Phase 2 EC2에서 다시 잰다.
