#!/bin/bash
# 장애를 하나 내고, 그림자 기록기(chaos/shadow.py)로 유실과 중복을 센다 (CLAUDE.md §10 Phase 6).
#   bash chaos/inject.sh producer        producer 프로세스를 kill -9
#   bash chaos/inject.sh consumer        consumer 프로세스를 kill -9
#   bash chaos/inject.sh kafka           브로커 파드를 유예 없이 삭제
#   bash chaos/inject.sh kafka-lost      저장하지 못한 이벤트가 있을 때 Kafka 디스크를 버리고 복구 절차를 밟는다
#   bash chaos/inject.sh kafka-lost-norewind 같은 장애에서 커서를 되돌리지 않는다. 유실이 나와야 성공이다
#   bash chaos/inject.sh jetstream 300   producer와 Jetstream 사이를 300초 동안 끊는다
#   bash chaos/inject.sh jetstream-2h    같은 차단을 2시간 동안 한다. PR마다 돌리지 않고 손으로 시작한다
#   bash chaos/inject.sh cursor-expired  60시간 끊긴 것처럼 커서를 과거로 돌린다. 되감기 한도(36시간)를 넘는다
#   bash chaos/inject.sh postgres        primary 파드를 유예 없이 삭제 (자동 failover)
#   bash chaos/inject.sh replica-lag     복제를 끊어 replica를 뒤처지게 한 뒤 primary를 삭제한다. 커밋이 사라진다
#   bash chaos/inject.sh replica-lag-bug 같은 장애를 일부러 틀린 consumer로 낸다. 유실이 나와야 성공이다
#   bash chaos/inject.sh replica-down    replica를 60초 동안 없앤 뒤 돌아오게 한다
#   bash chaos/inject.sh disk-full       DB 2개와 Kafka가 함께 쓰는 디스크를 60초 동안 가득 채운다
#   bash chaos/inject.sh long-tx         읽기 트랜잭션을 60초 열어 두고 파티션 관리와 REPACK을 돌린다
#   bash chaos/inject.sh long-tx-nolimit 같은 상황에서 REPACK을 잠금 대기 제한 없이 돌린다
# 기본은 kind다. RUNTIME=k3s면 k3s 노드에서 직접 돈다. 운영에서는 사람이 승인한 때만 실행한다
# (docs/runbooks/chaos-production.md). 운영 데이터를 잃을 수 없는 시나리오 4개만 받는다.
# 장애가 실제로 나지 않았거나, 유실이나 틀린 롤업이 있으면 0이 아닌 코드로 끝난다.
set -euo pipefail

SCENARIO=${1:?producer, consumer, kafka, kafka-lost, kafka-lost-norewind, jetstream, jetstream-2h, cursor-expired, postgres, replica-lag, replica-lag-bug, replica-down, disk-full, long-tx, long-tx-nolimit 중 하나}
BLOCK_S=${2:-300}
[ "$SCENARIO" != jetstream-2h ] || BLOCK_S=7200
START_HOURS_AGO=0
# 서버는 36시간보다 조금 더 오래 보관할 때가 있다. 37시간은 거절되지 않은 적이 있어 넉넉히 둔다.
[ "$SCENARIO" != cursor-expired ] || START_HOURS_AGO=60
KAFKA_LOST=""
[[ "$SCENARIO" != kafka-lost* ]] || KAFKA_LOST=1
NS=bluesky
NODE=bluesky-control-plane
RUNTIME=${RUNTIME:-kind}
SHADOW_MEMORY=4Gi # 2시간이면 이벤트 100만 건이 넘는 키를 메모리에 올려 비교한다
if [ "$RUNTIME" = k3s ]; then
  case "$SCENARIO" in
    producer | consumer | kafka | jetstream) ;;
    *) echo "FAIL: 운영에서는 돌리지 않는 시나리오: $SCENARIO" >&2; exit 1 ;;
  esac
  export KUBECONFIG=${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}
  SHADOW_MEMORY=512Mi # 노드 전체가 4GB다. 넘치면 DB나 Kafka 대신 기록기가 죽어야 한다
fi
LAG_S=20             # primary를 지우기 전에 복제를 끊어 두는 시간
HOLD_S=60            # kafka-lost, replica-down, disk-full, long-tx에서 장애를 유지하는 시간
LOCK_LIMIT=5s        # 잠금을 기다리는 최대 시간. maintain_partitions()와 같은 값이다
DATA_DIR=/var/local-path-provisioner # 노드에서 볼륨이 모두 있는 곳. disk-full은 kind-up.sh가 크기를 제한한다
SETTLE_S=20          # 장애 전과 회복 뒤에 정상 상태로 받는 시간
RESUME_TIMEOUT_S=600 # 장애가 끝난 뒤 DB 저장이 다시 시작될 때까지. K8s의 재시작 대기(최대 5분)보다 길어야 한다

cd "$(dirname "$0")"
k() { kubectl -n "$NS" "$@"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
# 노드에서 명령을 실행한다. kind의 노드는 도커 컨테이너이고, k3s의 노드는 지금 이 서버다.
node() {
  if [ "$RUNTIME" = k3s ]; then sudo "$@"; else docker exec "$NODE" "$@"; fi
}
pod() { k get pod -l "$1" -o jsonpath="{.items[0].$2}"; }

# 데이터와 같은 트랜잭션에서 저장하는 값이라, 커지면 저장이 되고 있다는 뜻이다 (ADR-007).
# primary가 바뀌는 중이면 빈 값이 나온다.
offsets_on() {
  k exec "$1" -c postgres -- psql -U postgres -d bluesky -tAc \
    "SELECT sum(next_offset) FROM consumer_offsets" 2> /dev/null
}
offsets() {
  local primary
  primary=$(pod "cnpg.io/cluster=pg,cnpg.io/instanceRole=primary" metadata.name 2> /dev/null) || return 0
  offsets_on "$primary" || true
}
wait_storing() {
  local before="" now deadline=$((SECONDS + RESUME_TIMEOUT_S))
  while true; do
    now=$(offsets)
    if [ -n "$before" ] && [ -n "$now" ] && [ "$now" -gt "$before" ]; then return; fi
    before=${before:-$now}
    [ "$SECONDS" -lt "$deadline" ] || fail "${RESUME_TIMEOUT_S}초 안에 저장이 재개되지 않음"
    sleep 1
  done
}

# 이벤트 토픽의 파티션별 끝 offset을 더한 값.
kafka_end() {
  k exec kafka-0 -c kafka -- env KAFKA_HEAP_OPTS=-Xmx128m /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:9092 --topic jetstream.events | awk -F: '{sum += $3} END {print sum}'
}

# 노드에서 패킷을 버린다. 거절(RST)이 아니라 응답이 없는 상태라 더 늦게 알아챈다.
# 규칙마다 나가는 쪽과 들어오는 쪽을 따로 넣는다. 한쪽만 막으면 이미 보낸 데이터가 계속 들어온다.
# k3s에서 filter 표에 넣은 규칙은 약 3분 30초 뒤에 듣지 않았다(k3s가 자기 규칙을 맨 앞에 다시 넣는
# 것으로 보인다). mangle 표는 filter보다 먼저 거치므로 그 영향을 받지 않는다.
blocked=()
block() {
  # shellcheck disable=SC2086  # 규칙 문자열을 낱말로 나눠야 한다
  node iptables -t mangle -I FORWARD -p tcp $1 -j DROP
  blocked+=("$1")
}
unblock() {
  local rule
  for rule in "${blocked[@]}"; do
    # shellcheck disable=SC2086
    node iptables -t mangle -D FORWARD -p tcp $rule -j DROP
  done
  blocked=()
}
cleanup() {
  unblock
  if [ "$RUNTIME" = kind ]; then
    docker exec "$NODE" rm -f "$DATA_DIR/fill"
    kubectl taint node "$NODE" chaos- > /dev/null 2>&1 || true
  fi
  k delete pod chaos-shadow --ignore-not-found --wait=false > /dev/null
  k delete configmap chaos-shadow --ignore-not-found > /dev/null
}
trap cleanup EXIT

# 컨테이너 안에서는 1번 프로세스에 SIGKILL이 듣지 않는다. 노드의 containerd에 시킨다.
kill_container() {
  local id
  id=$(pod "app=$1" 'status.containerStatuses[0].containerID')
  local ctr=(ctr)
  [ "$RUNTIME" = kind ] || ctr=(k3s ctr)
  node "${ctr[@]}" -n k8s.io task kill --signal SIGKILL "${id#containerd://}"
}

sql() {
  local pod=$1
  shift
  k exec "$pod" -c postgres -- psql -U postgres -d bluesky -v ON_ERROR_STOP=1 -tA "$@"
}

# 정리(checkpoint, 세그먼트 삭제)로 빈자리가 생기면 다시 채운다. 1MB로 채우고 남은 자투리는 4KB로 채운다.
fill_disk() {
  local until=$((SECONDS + HOLD_S))
  while [ "$SECONDS" -lt "$until" ]; do
    docker exec "$NODE" bash -c "for bs in 1M 4K; do dd if=/dev/zero bs=\$bs >> $DATA_DIR/fill; done" 2> /dev/null || true
    sleep 2
  done
}

# primary 파드를 유예 없이 지우고 새 primary가 정해질 때까지 기다린다. old와 new에 이름을 남긴다.
lose_primary() {
  local deadline=$((SECONDS + RESUME_TIMEOUT_S))
  old=$(k get cluster pg -o jsonpath='{.status.currentPrimary}')
  k delete pod "$old" --grace-period=0 --force
  until new=$(k get cluster pg -o jsonpath='{.status.currentPrimary}') && [ "$new" != "$old" ]; do
    [ "$SECONDS" -lt "$deadline" ] || fail "새 primary가 생기지 않음"
    sleep 1
  done
}

echo "scenario: $SCENARIO"
# 앞 회차가 중간에 실패했으면 기록기가 아직 지워지는 중일 수 있다.
k delete pod chaos-shadow --ignore-not-found
k wait --for=condition=Ready cluster/pg --timeout=300s
if [ "$SCENARIO" = replica-lag-bug ]; then
  # 되돌리지 않는다. 이 시나리오의 클러스터는 다른 시나리오와 나눠 쓰지 않는다.
  k create configmap chaos-consumer --from-file=kafka_offset_consumer.py --dry-run=client -o yaml | k apply -f -
  k patch deploy consumer -p '{"spec": {"template": {"spec": {
    "containers": [{"name": "consumer", "command": ["python", "-m", "chaos.kafka_offset_consumer"],
                    "volumeMounts": [{"name": "chaos", "mountPath": "/app/chaos"}]}],
    "volumes": [{"name": "chaos", "configMap": {"name": "chaos-consumer"}}]}}}}'
fi
if [ "$SCENARIO" = disk-full ]; then
  # 앞 회차에서 여러 번 재시작했으면 K8s의 재시작 대기가 길어져 있다. 아래 앱 파드와 같은 이유다.
  # DB primary는 지우면 failover가 나서 그대로 둔다.
  k delete pod kafka-0
  k delete pod -l cnpg.io/cluster=pg,cnpg.io/instanceRole=replica
  sleep 5
  k rollout status statefulset/kafka --timeout=300s
  k wait --for=condition=Ready cluster/pg --timeout=300s
fi
# 파드를 새로 만들어 시작한다. 같은 파드를 거듭 죽이면 K8s가 재시작을 점점 늦춰 회차마다 조건이 달라진다.
# 운영에서는 한 번만 돌리므로, 수집을 더 멈추지 않게 건너뛴다.
[ "$RUNTIME" = k3s ] || k rollout restart deploy/producer deploy/consumer
k rollout status deploy/producer --timeout=180s
k rollout status deploy/consumer --timeout=180s
# 옛 consumer 파드가 종료 중이면 그 파드를 죽이고 끝날 수 있다. 앱마다 파드가 하나만 남을 때까지 기다린다.
until [ "$(k get pod -l 'app in (producer,consumer)' -o name | wc -l)" = 2 ]; do sleep 1; done
wait_storing

# 앱 이미지에 필요한 라이브러리와 common/, producer/가 있다. 스크립트만 ConfigMap으로 /app/chaos에 넣는다.
image=$(k get deploy consumer -o jsonpath='{.spec.template.spec.containers[0].image}')
k create configmap chaos-shadow --from-file=probe.py --from-file=shadow.py
k apply -f - << YAML
apiVersion: v1
kind: Pod
metadata:
  name: chaos-shadow
spec:
  restartPolicy: Never
  enableServiceLinks: false
  containers:
    - name: shadow
      image: $image
      imagePullPolicy: IfNotPresent
      command: ["python", "-m", "chaos.shadow"]
      env:
        - name: DATABASE_URL
          valueFrom:
            secretKeyRef: {name: pg-app, key: uri}
        - {name: START_HOURS_AGO, value: "$START_HOURS_AGO"}
        - {name: KAFKA_LOST, value: "$KAFKA_LOST"}
      resources:
        requests: {cpu: 10m, memory: 64Mi}
        limits: {memory: $SHADOW_MEMORY}
      volumeMounts:
        - {name: script, mountPath: /app/chaos}
  volumes:
    - name: script
      configMap: {name: chaos-shadow}
YAML
k wait --for=condition=Ready pod/chaos-shadow --timeout=120s
deadline=$((SECONDS + 60))
until k logs chaos-shadow | grep shadow_ready > /dev/null; do
  [ "$SECONDS" -lt "$deadline" ] || fail "기록기가 시작하지 못함: $(k logs chaos-shadow --tail=5)"
  sleep 1
done
sleep "$SETTLE_S"

# 장애를 내고, 정말 났는지 확인할 값을 proof에 남긴다. 헛친 실험이 "유실 0"으로 기록되면 안 된다.
fault_at=$(date -u +%FT%TZ)
echo "fault: $fault_at"
case "$SCENARIO" in
  producer | consumer)
    kill_container "$SCENARIO"
    sleep 3
    wait_storing
    restarts=$(pod "app=$SCENARIO" 'status.containerStatuses[0].restartCount')
    reason=$(pod "app=$SCENARIO" 'status.containerStatuses[0].lastState.terminated.exitCode')
    proof="재시작 $restarts번, 종료 코드 $reason"
    [ "$reason" = 137 ] || fail "SIGKILL로 죽지 않음: $proof"
    ;;
  kafka)
    old=$(k get pod kafka-0 -o jsonpath='{.metadata.uid}')
    k delete pod kafka-0 --grace-period=0 --force
    until new=$(k get pod kafka-0 -o jsonpath='{.metadata.uid}' 2> /dev/null) && [ "$new" != "$old" ]; do
      sleep 1
    done
    k wait --for=condition=Ready pod/kafka-0 --timeout=300s
    wait_storing
    proof="새 파드 $new"
    ;;
  kafka-lost | kafka-lost-norewind)
    primary=$(k get cluster pg -o jsonpath='{.status.currentPrimary}')
    # consumer만 멈춰, Kafka에는 있고 DB에는 없는 이벤트를 쌓는다.
    k scale deploy/consumer --replicas=0
    k wait --for=delete pod -l app=consumer --timeout=120s
    sleep "$HOLD_S"
    unstored=$(($(kafka_end) - $(offsets)))
    [ "$unstored" -gt 0 ] || fail "저장하지 못한 이벤트가 쌓이지 않음"
    k scale statefulset/kafka --replicas=0
    k delete pod kafka-0 --grace-period=0 --force --ignore-not-found
    k wait --for=delete pod/kafka-0 --timeout=120s
    # 런북(docs/runbooks/kafka-lost.md)과 같은 순서로, 새 Kafka를 만들기 전에 앱을 모두 멈춘다.
    # 종료하면서 커서를 한 번 더 저장한다. 파드가 사라진 뒤에 되돌려야 덮어쓰이지 않는다.
    k scale deploy/producer --replicas=0
    k wait --for=delete pod -l app=producer --timeout=120s
    k delete pvc data-kafka-0
    k scale statefulset/kafka --replicas=1
    k rollout status statefulset/kafka --timeout=300s
    k delete job kafka-topics
    kubectl apply -k ../deploy/k8s > /dev/null
    k wait --for=condition=complete job/kafka-topics --timeout=300s
    if [ "$SCENARIO" = kafka-lost ]; then
      before=$(sql "$primary" -c "SELECT cursor_seq FROM ingest_cursor")
      k exec -i "$primary" -c postgres -- psql -U postgres -d bluesky -v ON_ERROR_STOP=1 < ../db/recover-kafka-lost.sql
      after=$(sql "$primary" -c "SELECT cursor_seq FROM ingest_cursor")
    fi
    restarted=$(sql "$primary" -c "SELECT now()")
    k scale deploy/consumer --replicas=1
    # consumer를 먼저 켠다. 이벤트가 몰려 새 Kafka의 끝이 옛 offset을 지나 버리면 consumer는 새로 만들어진
    # 것을 알아챌 수 없다. 방금 만든 클러스터는 옛 offset이 작아서 실제로 그런 적이 있다.
    deadline=$((SECONDS + RESUME_TIMEOUT_S))
    until k logs deploy/consumer 2> /dev/null | grep consumer_assigned > /dev/null; do
      [ "$SECONDS" -lt "$deadline" ] || fail "consumer가 시작하지 못함"
      sleep 1
    done
    sleep 3
    k scale deploy/producer --replicas=1
    # offset이 0부터 다시 시작해서 wait_storing의 비교(전보다 커짐)를 쓸 수 없다.
    # 파티션 3개가 모두 새 offset을 저장할 때까지 기다린다. 옛 값이 남으면 기록기가 일찍 비교한다.
    deadline=$((SECONDS + RESUME_TIMEOUT_S))
    until [ "$(sql "$primary" -c "SELECT count(*) FROM consumer_offsets WHERE updated_at > '$restarted'")" = 3 ]; do
      [ "$SECONDS" -lt "$deadline" ] || fail "저장이 재개되지 않음: $(k logs deploy/consumer --tail=20)"
      sleep 1
    done
    proof="저장 못 한 메시지 ${unstored}건과 함께 Kafka 디스크 삭제, 커서 ${before:-그대로} → ${after:-그대로}"
    ;;
  jetstream | jetstream-2h)
    ip=$(pod app=producer status.podIP)
    block "-s $ip --dport 443"
    block "-d $ip --sport 443"
    sleep "$BLOCK_S"
    unblock
    wait_storing
    # 운영 파드의 로그에는 예전 끊김도 있다. 이번 장애 뒤의 것만 증거로 본다.
    proof=$(k logs deploy/producer --since-time="$fault_at" | grep jetstream_disconnected | tail -1) || fail "producer의 연결이 끊기지 않음"
    ;;
  cursor-expired)
    k scale deploy/producer --replicas=0
    # 종료하면서 커서를 한 번 더 저장한다. 파드가 사라진 뒤에 바꿔야 덮어쓰이지 않는다.
    k wait --for=delete pod -l app=producer --timeout=120s
    cursor=$(k logs chaos-shadow | awk '/^shadow_old_cursor/ {print $2}')
    primary=$(k get cluster pg -o jsonpath='{.status.currentPrimary}')
    # 회차마다 거의 같은 이벤트를 다시 받는다. 앞 회차의 행이 남아 있으면 유실이 있어도 가려진다.
    sql "$primary" -c "TRUNCATE post_events, post_counts_minute, account_events"
    sql "$primary" -c "UPDATE ingest_cursor SET cursor_seq = $cursor, updated_at = now()"
    k scale deploy/producer --replicas=1
    k rollout status deploy/producer --timeout=180s
    # consumer가 전에 쌓인 메시지를 저장하는 중이면 wait_storing만으로는 바로 통과한다. 기록부터 기다린다.
    deadline=$((SECONDS + RESUME_TIMEOUT_S))
    until gap=$(sql "$primary" -c "SELECT last_cursor, new_floor FROM ingest_gaps WHERE last_cursor = $cursor") \
      && [ -n "$gap" ]; do
      [ "$SECONDS" -lt "$deadline" ] || fail "한도를 넘긴 기록이 없음: $(k logs deploy/producer --tail=20)"
      sleep 1
    done
    wait_storing
    proof="ingest_gaps $gap"
    ;;
  postgres)
    lose_primary
    wait_storing
    proof="primary $old → $new"
    ;;
  replica-lag | replica-lag-bug)
    old=$(k get cluster pg -o jsonpath='{.status.currentPrimary}')
    replica=$(pod "cnpg.io/cluster=pg,cnpg.io/instanceRole=replica" metadata.name)
    primary_ip=$(k get pod "$old" -o jsonpath='{.status.podIP}')
    replica_ip=$(k get pod "$replica" -o jsonpath='{.status.podIP}')
    block "-s $replica_ip -d $primary_ip --dport 5432"
    block "-s $primary_ip -d $replica_ip --sport 5432"
    sleep "$LAG_S"
    behind=$(($(offsets_on "$old") - $(offsets_on "$replica")))
    [ "$behind" -gt 0 ] || fail "replica가 뒤처지지 않음"
    lose_primary
    unblock
    wait_storing
    proof="primary $old → $new, replica가 못 받은 메시지 ${behind}건 이상"
    ;;
  replica-down)
    primary=$(k get cluster pg -o jsonpath='{.status.currentPrimary}')
    replica=$(pod "cnpg.io/cluster=pg,cnpg.io/instanceRole=replica" metadata.name)
    # 오퍼레이터가 파드를 바로 다시 만든다. 노드에 자리를 주지 않아 Pending으로 묶어 둔다.
    kubectl taint node "$NODE" chaos=replica-down:NoSchedule
    k delete pod "$replica"
    sleep "$HOLD_S"
    connected=$(sql "$primary" -c "SELECT count(*) FROM pg_stat_replication WHERE application_name = '$replica'")
    [ "$connected" = 0 ] || fail "replica가 멈추지 않음"
    target=$(offsets_on "$primary")
    kubectl taint node "$NODE" chaos-
    back=$SECONDS
    # 멈춘 동안의 변경을 모두 받아야 돌아온 것이다. 파드가 Ready인 것만으로는 부족하다.
    until now=$(offsets_on "$replica") && [ "${now:-0}" -ge "$target" ]; do
      [ $((SECONDS - back)) -lt "$RESUME_TIMEOUT_S" ] || fail "replica가 따라잡지 못함"
      sleep 1
    done
    [ "$(k get cluster pg -o jsonpath='{.status.currentPrimary}')" = "$primary" ] || fail "primary가 바뀜"
    wait_storing
    proof="replica $replica 연결 0개로 ${HOLD_S}초, 돌아와서 따라잡기까지 $((SECONDS - back))초"
    ;;
  disk-full)
    docker exec "$NODE" df -h "$DATA_DIR"
    fill_disk
    free=$(docker exec "$NODE" df --output=avail -k "$DATA_DIR" | tail -1)
    # 비우기 전에 센다. 오퍼레이터는 공간이 없으면 PostgreSQL을 아예 시작하지 않고 low-disk space라고 남긴다.
    errors=""
    for target in kafka-0/kafka pg-1/postgres pg-2/postgres; do
      # 재시작했으면 증거가 이전 컨테이너의 로그에 있다.
      count=$({ k logs "${target%/*}" -c "${target#*/}" --since-time="$fault_at"
        k logs "${target%/*}" -c "${target#*/}" --previous --since-time="$fault_at"; } 2> /dev/null \
        | grep -ciE "no space left on device|low-disk space" || true)
      restarts=$(k get pod "${target%/*}" -o jsonpath='{.status.containerStatuses[0].restartCount}')
      errors="$errors ${target%/*}(공간 없음 ${count}줄, 누적 재시작 ${restarts}번)"
    done
    docker exec "$NODE" rm -f "$DATA_DIR/fill"
    echo "disk freed: $(date -u +%FT%TZ)"
    wait_storing
    for app in producer consumer; do
      errors="$errors $app(재시작 $(pod "app=$app" 'status.containerStatuses[0].restartCount')번)"
    done
    proof="남은 공간 ${free// /}KB,$errors"
    grep -E '공간 없음 [1-9]' <<< "$proof" > /dev/null || fail "디스크가 찬 영향이 없음: $proof"
    ;;
  long-tx | long-tx-nolimit)
    primary=$(k get cluster pg -o jsonpath='{.status.currentPrimary}')
    # 부모 테이블을 한 번 읽은 트랜잭션은 끝날 때까지 모든 파티션의 읽기 잠금을 쥔다.
    sql "$primary" -c BEGIN -c "SELECT 1 FROM post_events LIMIT 1" -c "SELECT pg_sleep($HOLD_S)" -c COMMIT > /dev/null &
    long_tx=$!
    sleep 5
    # 지금 쓰는 파티션. 새로 만든 DB의 처음 며칠은 1시간이 아니라 하루 단위다 (db/migrations/006).
    partition=$(sql "$primary" -c "SELECT coalesce(to_regclass('post_events_$(date -u +%Y%m%d%H)'),
                                                   to_regclass('post_events_$(date -u +%Y%m%d)'))")
    if [ "$SCENARIO" = long-tx ]; then
      result=$(sql "$primary" -c "SET ROLE app" -c "SELECT * FROM maintain_partitions(3)" 2>&1 || true)
      grep "lock timeout" <<< "$result" > /dev/null || fail "파티션 관리가 잠금을 기다리지 않음: $result"
      limit=$LOCK_LIMIT
    else
      limit=0
    fi
    started=$SECONDS
    result=$(sql "$primary" -c "SET lock_timeout = '$limit'" -c "REPACK (CONCURRENTLY) $partition" 2>&1 || true)
    proof="잠금 대기 제한 $limit, REPACK $((SECONDS - started))초: $(tr '\n' ' ' <<< "$result")"
    wait "$long_tx"
    wait_storing
    if [ "$SCENARIO" = long-tx ]; then
      grep "lock timeout" <<< "$result" > /dev/null || fail "REPACK이 포기하지 않음: $proof"
    else
      grep -x REPACK <<< "$result" > /dev/null || fail "REPACK이 끝나지 않음: $proof"
    fi
    ;;
  *) fail "모르는 시나리오: $SCENARIO" ;;
esac
echo "storing again: $(date -u +%FT%TZ)"
echo "proof: $proof"

sleep "$SETTLE_S"
k exec chaos-shadow -- touch /tmp/stop
until phase=$(k get pod chaos-shadow -o jsonpath='{.status.phase}') \
  && { [ "$phase" = Succeeded ] || [ "$phase" = Failed ]; }; do
  sleep 2
done
k logs chaos-shadow
echo "== 앱 로그 (끊김과 재시도) =="
for app in producer consumer; do
  k logs "deploy/$app" | grep -E '^\{.*(disconnected|failed|error|assigned)|^Traceback|^[A-Za-z_.]+: ' | tail -20 || true
done
if [ "$SCENARIO" = replica-lag-bug ] || [ "$SCENARIO" = kafka-lost-norewind ]; then
  # 여기서 유실을 못 잡으면 replica-lag와 kafka-lost의 "유실 0"도 믿을 수 없다.
  k logs chaos-shadow | grep shadow_report | grep -v '"lost": 0,' > /dev/null || fail "유실이 재현되지 않음"
  if [ "$SCENARIO" = kafka-lost-norewind ]; then
    # 사람이 절차를 잊어도 유실은 드러나야 한다 (CLAUDE.md §4-5). 파티션 3개가 한 줄씩 남긴다.
    k logs chaos-shadow | grep shadow_report | grep '"new_ingest_gaps": 3}' > /dev/null || fail "유실이 기록되지 않음"
  fi
  echo OK
  exit 0
fi
[ "$phase" = Succeeded ] || fail "검증 실패 (위 shadow_report 참고)"
if [[ "$SCENARIO" = jetstream* ]]; then
  # 차단이 중간에 풀려도 유실은 0으로 나온다. 정한 시간만큼 정말 멈췄는지 따로 본다.
  gap=$(k logs chaos-shadow | grep shadow_report | grep -oE '"longest_store_gap_s": [0-9]+' | grep -oE '[0-9]+$')
  [ "$gap" -ge "$BLOCK_S" ] || fail "차단이 중간에 풀림 (저장이 ${gap}초만 멈춤)"
fi
echo OK
