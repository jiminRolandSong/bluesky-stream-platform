# ADR-009: 파티셔닝 = `rev_time` RANGE, 하루 단위(초안), 원본 3일 보존, 손으로 쓴 SQL 함수로 관리

한국어 · [English](009-partitioning-retention.en.md)

- 상태: 승인 (2026-12-13, PR #2)

## 결정
- `post_events`를 `rev_time` 기준 **RANGE 파티션**으로 나눈다. 초안 단위는 **하루**다.
- 미래 파티션은 **3일 앞까지** 미리 만든다. 범위 밖 값은 `DEFAULT` 파티션으로 들어가고, 이 파티션에 행이 생기면 알림을 보낸다(시계가 틀어진 PDS 같은 이상 신호).
- **보존 3일:** 오늘(UTC)과 그 앞 3일을 남기고, 더 오래된 파티션은 `DROP`한다. `DELETE`는 쓰지 않는다. 롤업 테이블은 영구 보존한다.
- 파티션 생성·삭제는 **손으로 쓴 SQL 함수 하나**(`maintain_partitions()`)로 하고, K8s CronJob이 1시간마다 부른다.

## 검토한 선택지
| 선택지 | 장점 | 탈락 이유 |
|---|---|---|
| 파티션 없음 | 가장 단순 | 보존 기간 삭제가 `DELETE`가 되어 bloat과 WAL이 커짐. 이 프로젝트가 보여줄 설계가 사라짐 |
| 1시간 단위 | 프루닝이 촘촘, 드롭 단위가 작음 | 3일 보존이면 파티션 72개 + 미래분. 하루 볼륨이 작으면 과함 (실측 후 재검토) |
| 하루 단위 | 3일 보존이면 파티션 6개 남짓, 설명이 쉬움 | 채택 (초안) |
| pg_partman | 검증된 도구 | CNPG 기본 이미지에 없을 수 있고, 손으로 쓴 함수보다 설명할 게 많음. Phase 4에서 비교 대상으로 둠 |

## 근거
1. `DROP`은 메타데이터만 바꾸므로 bloat과 WAL이 거의 없다. Phase 4에서 `DELETE`와 숫자로 비교한다(GH Archive처럼 한 가지만 바꿔 측정).
2. `rev_time`은 서버가 발급한 시각이라 클라이언트가 넣는 `createdAt`보다 범위 밖 값이 드물다.
3. 3일 보존과 30GB 디스크는 하루 볼륨 추정치(primary + replica 합쳐 2~4GB)에 맞춘 값이다.

## 대가
- 볼륨이 추정치라 단위·보존 기간이 바뀔 수 있다. Phase 1 실측 → Phase 4에서 이 ADR을 승인 또는 대체한다.

## 정정
- 2026-12-23: 삭제 방식을 `DETACH ... CONCURRENTLY` + `DROP`에서 `DROP`으로 바꿨다. `DEFAULT` 파티션이 있는 테이블에서는 PostgreSQL 19가 `DETACH ... CONCURRENTLY`를 거부한다(`cannot detach partitions concurrently when a default partition exists`). `DROP`은 부모 테이블을 잠깐 잠그므로 `lock_timeout` 5초를 두고, 못 얻으면 다음 시간에 다시 시도한다.
- 2026-12-23: 파티션 자동 관리를 Phase 4에서 Phase 2로 앞당겼다. 실측한 행 크기(약 1.1KB)와 초당 34~60건으로 계산하면 하루 약 6.5~11GB(primary + replica)라, 근거 3의 추정(2~4GB)과 30GB 디스크로는 3일 보존이 안 된다. 보존 3일은 유지하고 데이터 디스크를 60GB로 늘린다(ADR-010).

## 다시 검토할 조건
- 하루 파티션 하나가 2GB를 넘거나, 대표 쿼리가 하루보다 훨씬 짧은 구간만 읽을 때 (1시간 단위)
