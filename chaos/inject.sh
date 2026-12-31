#!/bin/bash
# 장애를 하나 내고, 그림자 기록기(chaos/shadow.py)로 유실과 중복을 센다 (CLAUDE.md §10 Phase 6).
#   bash chaos/inject.sh producer        producer 프로세스를 kill -9
#   bash chaos/inject.sh consumer        consumer 프로세스를 kill -9
#   bash chaos/inject.sh kafka           브로커 파드를 유예 없이 삭제
#   bash chaos/inject.sh jetstream 300   producer와 Jetstream 사이를 300초 동안 끊는다
#   bash chaos/inject.sh postgres        primary 파드를 유예 없이 삭제 (자동 failover)
# kind 전용이다. 노드(도커 컨테이너)에 직접 명령을 보낸다.
# 장애가 실제로 나지 않았거나, 유실이나 틀린 롤업이 있으면 0이 아닌 코드로 끝난다.
set -euo pipefail

SCENARIO=${1:?producer, consumer, kafka, jetstream, postgres 중 하나}
BLOCK_S=${2:-300}
NS=bluesky
NODE=bluesky-control-plane
SETTLE_S=20          # 장애 전과 회복 뒤에 정상 상태로 받는 시간
RESUME_TIMEOUT_S=300 # 장애가 끝난 뒤 DB 저장이 다시 시작될 때까지

cd "$(dirname "$0")"
k() { kubectl -n "$NS" "$@"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
pod() { k get pod -l "$1" -o jsonpath="{.items[0].$2}"; }

# 데이터와 같은 트랜잭션에서 저장하는 값이라, 커지면 저장이 되고 있다는 뜻이다 (ADR-007).
# primary가 바뀌는 중이면 빈 값이 나온다.
offsets() {
  local primary
  primary=$(pod "cnpg.io/cluster=pg,cnpg.io/instanceRole=primary" metadata.name 2> /dev/null) || return 0
  k exec "$primary" -c postgres -- psql -U postgres -d bluesky -tAc \
    "SELECT sum(next_offset) FROM consumer_offsets" 2> /dev/null || true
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

# 나가는 쪽과 들어오는 쪽을 모두 버린다. 거절(RST)이 아니라 응답이 없는 상태라 더 늦게 알아챈다.
blocked_ip=""
firewall() {
  docker exec "$NODE" iptables "$1" FORWARD -s "$blocked_ip" -p tcp --dport 443 -j DROP
  docker exec "$NODE" iptables "$1" FORWARD -d "$blocked_ip" -p tcp --sport 443 -j DROP
}
unblock() {
  [ -z "$blocked_ip" ] || firewall -D
  blocked_ip=""
}
cleanup() {
  unblock
  k delete pod chaos-shadow --ignore-not-found --wait=false > /dev/null
  k delete configmap chaos-shadow --ignore-not-found > /dev/null
}
trap cleanup EXIT

# 컨테이너 안에서는 1번 프로세스에 SIGKILL이 듣지 않는다. 노드의 containerd에 시킨다.
kill_container() {
  local id
  id=$(pod "app=$1" 'status.containerStatuses[0].containerID')
  docker exec "$NODE" ctr -n k8s.io task kill --signal SIGKILL "${id#containerd://}"
}

echo "scenario: $SCENARIO"
k wait --for=condition=Ready cluster/pg --timeout=300s
# 파드를 새로 만들어 시작한다. 같은 파드를 거듭 죽이면 K8s가 재시작을 점점 늦춰 회차마다 조건이 달라진다.
k rollout restart deploy/producer deploy/consumer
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
      resources:
        requests: {cpu: 10m, memory: 64Mi}
        limits: {memory: 256Mi}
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
echo "fault: $(date -u +%FT%TZ)"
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
  jetstream)
    blocked_ip=$(pod app=producer status.podIP)
    firewall -I
    sleep "$BLOCK_S"
    unblock
    wait_storing
    proof=$(k logs deploy/producer | grep jetstream_disconnected | tail -1) || fail "producer의 연결이 끊기지 않음"
    ;;
  postgres)
    old=$(k get cluster pg -o jsonpath='{.status.currentPrimary}')
    k delete pod "$old" --grace-period=0 --force
    deadline=$((SECONDS + RESUME_TIMEOUT_S))
    until new=$(k get cluster pg -o jsonpath='{.status.currentPrimary}') && [ "$new" != "$old" ]; do
      [ "$SECONDS" -lt "$deadline" ] || fail "새 primary가 생기지 않음"
      sleep 1
    done
    wait_storing
    proof="primary $old → $new"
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
  k logs "deploy/$app" | grep -E 'disconnected|failed|error|assigned|Traceback' | tail -20 || true
done
[ "$phase" = Succeeded ] || fail "검증 실패 (위 shadow_report 참고)"
echo OK
