# 런북: 알림 메일이 왔을 때

한국어 · [English](alerts.en.md)

알림 8개(ADR-015)마다 먼저 볼 것과 할 일을 적는다. 조건식은 [`alerts.tf`](../../infra/terraform/grafana/alerts.tf)에 있다.

## 먼저 (모든 알림)
1. Grafana 대시보드 **Bluesky Stream Platform**을 연다. **Delay behind real time**이 줄고 있으면 이미 회복 중이다.
2. EC2 콘솔에서 `bluesky-stream-node`가 `running`인지 본다. Spot 회수로 멈췄으면 자동으로 다시 켜진다. 지금까지 가장 긴 중단은 약 16분이었다.
3. 노드에 접속한다: EC2 → 노드 선택 → **연결** → **Session Manager**. 파드를 본다.
   ```
   sudo k3s kubectl -n bluesky get pods
   ```

**시간 제한:** 수집이 멈춘 지 **36시간**이 지나면 Jetstream에서 다시 받을 수 없어 유실이 된다(ADR-003). 그 안에만 고치면 된다.

## 알림별

### 저장이 멈춤
마지막으로 저장한 이벤트가 20분보다 오래됐다.
- `RESTARTS`가 늘고 있는 파드의 로그를 본다.
  ```
  sudo k3s kubectl -n bluesky logs deploy/producer --previous --tail=50
  sudo k3s kubectl -n bluesky logs deploy/consumer --previous --tail=50
  ```
- 같은 오류로 반복해서 죽으면 재시작으로는 낫지 않는다. 코드나 설정을 고친다. 예: [2026-12-27 수집 중단](../results/2026-12-27-ingest-outage.md).
- 다시 켠 뒤에는 **Consumer lag**를 지켜본다. Kafka는 파티션당 1GB까지만 보관하므로, consumer보다 producer가 훨씬 빠르면 저장 전에 지워진다.

### 지표가 끊김
producer, consumer, 디스크 중 하나의 지표가 20분 동안 없다.
- 노드가 꺼져 있고 돌아오지 않으면 EC2 콘솔에서 Spot 요청 상태와 Budgets 중지 액션($25)이 걸렸는지 본다.
- 노드가 켜져 있고 앱이 정상이면 Collector를 본다. `401`이면 [토큰 런북](grafana-token.md)을 따른다.
  ```
  sudo k3s kubectl -n bluesky logs deploy/otel-collector --tail=50
  ```

### 데이터 유실
`ingest_gaps`에 유실이 기록됐다. 최근 기록을 본다.
```
PG=$(sudo k3s kubectl -n bluesky get pod -l cnpg.io/instanceRole=primary -o name)
sudo k3s kubectl -n bluesky exec $PG -c postgres -- psql -U postgres -d bluesky -c "SELECT * FROM ingest_gaps ORDER BY detected_at DESC LIMIT 5"
```
- `last_cursor`와 `new_floor` 사이가 빠진 구간이다. `source`가 `kafka:`로 시작하고 `new_floor`가 0이면 Kafka가 빈 디스크로 새로 만들어진 것이다. [Kafka 유실 런북](kafka-lost.md)을 따른다.
- Kafka에서 지워진 것이고 36시간이 안 지났으면 커서를 되돌려 다시 받을 수 있다. 운영 DB를 바꾸는 일이므로 사람이 승인한 뒤에 한다. 되돌린 사례는 [2026-12-27 기록](../results/2026-12-27-ingest-outage.md)에 있다.
- 결과와 상관없이 `docs/results/`에 원인을 남긴다.

### 디스크 부족
노드 디스크가 88% 넘게 찼다. 메일의 `mountpoint`가 `/disk/data`면 DB와 Kafka, `/disk/root`면 OS 디스크다.
- 파티션 정리가 실패했는지 본다.
  ```
  sudo k3s kubectl -n bluesky get jobs
  ```
- 실패했으면 `logs job/<이름>`으로 원인을 고치고 한 번 더 돌린다.
  ```
  sudo k3s kubectl -n bluesky create job --from=cronjob/partition-maintenance partition-manual
  ```
- 정리는 성공했는데도 찼으면 데이터가 평소보다 빨리 는 것이다. 디스크를 늘리거나(Terraform) 보존 일수를 줄인다(ADR-009).
- 디스크가 꽉 차면 Kafka는 여유가 500MB 이상 생길 때까지 시작하지 않는다. `logs kafka-0`에 `waiting for free disk`가 보이면 고장이 아니라 기다리는 것이니, 공간부터 만든다.
- PostgreSQL이나 Kafka의 파일을 손으로 지우지 않는다.

### 신선도 예산을 빠르게 / 천천히 씀
새 게시물이 30초 안에 저장되지 않는 비율이 높다. 데이터가 사라지는 것은 아니다.
- **Consumer lag**가 줄고 있으면 밀린 것을 따라잡는 중이다. 기다린다.
- lag가 계속 늘면 **Batch commit time**을 본다. 길어졌으면 DB가 느린 것이다.
- lag는 낮은데 늦으면 producer 앞단에서 늦은 것이다. **Disconnects**를 본다.

### 수집 예산을 빠르게 / 천천히 씀
Kafka에 1건도 저장되지 않은 분이 많다.
- EC2에서 Spot 회수가 있었는지 먼저 본다.
- 노드가 정상이면 producer 로그에서 연결 끊김과 재시작을 본다.

## 끝난 뒤
알림이 꺼진 것을 Grafana에서 확인한다. 20분 넘게 멈췄거나 유실이 있었으면 `docs/results/`에 기록한다.
