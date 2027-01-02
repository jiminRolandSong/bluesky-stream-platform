# 런북: Kafka 데이터를 통째로 잃었을 때

한국어 · [English](kafka-lost.en.md)

Kafka 디스크가 망가졌거나 노드를 잃어서 Kafka를 빈 디스크로 다시 만들 때 쓴다. 파드만 죽은 것이면 저절로 돌아오므로 쓰지 않는다.

**왜 그냥 켜면 안 되나:** producer의 커서는 Kafka까지 보낸 위치다. consumer가 아직 저장하지 못한 이벤트는 Kafka에만 있었으므로, 그대로 켜면 그만큼 유실된다. 커서를 DB에 저장된 곳보다 앞으로 되돌려 다시 받아야 한다.

**시간 제한:** 저장이 멈춘 지 36시간 안에 끝낸다. 넘긴 구간은 Jetstream에서 다시 받을 수 없고 `ingest_gaps`에 남는다(ADR-003).

순서를 바꾸지 않는다. 운영 노드에서 실행한다. 2번은 되돌릴 수 없다.

**이미 그냥 켰다면:** consumer가 이를 알아채고 `ingest_gaps`에 파티션마다 `new_floor`가 0인 행을 남긴다(알림 "데이터 유실"). 새 Kafka에 옛 offset보다 많은 메시지가 쌓인 뒤에 켰다면 남지 않는다. 아래 SQL의 기준인 "마지막 저장 시각"이 이미 지나갔으므로 3번을 그대로 쓰면 안 된다. 1번으로 앱을 멈추고, 저장이 멈춘 시각(`detected_at` 직전의 마지막 `inserted_at`)보다 10분 넘게 앞에 저장된 이벤트의 `source_seq`로 `ingest_cursor`를 직접 바꾼 뒤 4번으로 간다. 새 Kafka의 offset은 이미 맞으므로 지우지 않는다. 이 경우는 시험하지 않았다.

## 1. 앱 멈추기
```
alias kb='sudo k3s kubectl -n bluesky'
kb scale deploy/producer deploy/consumer --replicas=0
kb wait --for=delete pod -l 'app in (producer,consumer)' --timeout=120s
```
producer는 끝나면서 커서를 한 번 더 저장한다. 파드가 사라지기 전에 커서를 고치면 덮어쓰인다.

## 2. 빈 Kafka 만들기
노드를 새로 만들어 Kafka가 이미 비어 있으면 건너뛴다. **디스크에 남은 메시지가 모두 지워진다.** Kafka를 되살릴 방법이 정말 없는지 먼저 확인한다.
```
kb scale statefulset/kafka --replicas=0
kb wait --for=delete pod/kafka-0 --timeout=120s
kb delete pvc data-kafka-0
kb scale statefulset/kafka --replicas=1
kb rollout status statefulset/kafka --timeout=600s
kb delete job kafka-topics
kb apply -f https://raw.githubusercontent.com/jiminRolandSong/bluesky-stream-platform/main/deploy/k8s/kafka/topics-job.yaml
kb wait --for=condition=complete job/kafka-topics --timeout=300s
```

## 3. 커서 되돌리기
```
curl -sfLO https://raw.githubusercontent.com/jiminRolandSong/bluesky-stream-platform/main/db/recover-kafka-lost.sql
primary=$(kb get pod -l cnpg.io/cluster=pg,cnpg.io/instanceRole=primary -o name)
kb exec -i $primary -c postgres -- psql -U postgres -d bluesky -v ON_ERROR_STOP=1 < recover-kafka-lost.sql
```
저장이 멈추기 10분 전에 저장한 이벤트로 커서를 옮기고, 옛 offset을 지운다. 겹쳐 받는 이벤트는 기본 키가 걸러 낸다. `UPDATE 1`과 `COMMIT`이 나와야 한다. `post_events`를 모두 읽으므로 운영에서는 몇 분 걸릴 수 있다.

`null value in column "cursor_seq"` 오류면 그 10분 동안 저장된 이벤트가 없는 것이다. 아무것도 바뀌지 않았다. SQL의 `10 minutes`를 늘려 다시 실행한다.

## 4. 앱 켜고 확인하기
```
kb scale deploy/producer deploy/consumer --replicas=1
kb logs deploy/producer --tail=20
```
Grafana에서 **Consumer lag**가 줄고 마지막 이벤트 시각이 지금을 따라잡는지 본다. 밀린 이벤트가 많으면 초당 500건까지만 받는다(ADR-007).

## 되살릴 수 없는 것
`jetstream.dlq`도 함께 사라진다. 커서를 되돌린 지점보다 앞서 DLQ로 간 메시지는 잃는다.

## 노드까지 잃었을 때
DB를 먼저 S3 백업에서 되살린다([런북](pitr-rehearsal.md)). 되살린 DB에는 그 시각의 커서와 offset이 함께 들어 있으므로, 앱을 켜기 전에 3번을 그대로 실행한다. DB 복구와 이 절차는 각각 시험했지만, 새 노드에서 처음부터 끝까지 이어서 해 본 적은 없다.
