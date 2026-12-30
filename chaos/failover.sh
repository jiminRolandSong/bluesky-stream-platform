#!/bin/bash
# primary를 바꾸고 쓰기 중단 시간과 유실을 잰다 (CLAUDE.md §10 Phase 5).
#   bash chaos/failover.sh switchover   계획된 전환: 옛 primary가 정상 종료한 뒤 넘긴다
#   bash chaos/failover.sh delete       primary 파드를 지운다. PostgreSQL은 종료 신호를 받고 멈춘다
#   bash chaos/failover.sh freeze       primary 컨테이너를 얼린다. 연결은 살아 있는데 답이 없다
# CI(kind)에서 돈다. freeze는 노드에 명령을 보내므로 kind에서만 쓴다. 운영에서는 DB 쓰기가 잠시 멈추므로 사람이 승인한 때만 실행한다.
# 새 primary가 없거나, 파이프라인 이벤트가 빠지면 0이 아닌 코드로 끝난다.
set -euo pipefail

MODE=${1:?switchover, delete, freeze 중 하나}
NS=bluesky
CLUSTER=pg
SETTLE_S=15          # 바꾸기 전과 후에 정상 상태로 쓰는 시간
PROMOTE_TIMEOUT_S=300
RESUME_TIMEOUT_S=180 # 새 primary가 생긴 뒤 consumer가 다시 저장할 때까지
REJOIN_TIMEOUT_S=600 # 옛 primary가 replica로 돌아올 때까지. pg_rewind나 새 복제를 포함한다

cd "$(dirname "$0")"
k() { kubectl -n "$NS" "$@"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
cluster() { k get cluster "$CLUSTER" -o jsonpath="{.status.$1}"; }
streaming() {
  k exec "$1" -c postgres -- psql -U postgres -tAc \
    "SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming'" 2> /dev/null || echo 0
}
# 얼리고 녹이기. kind 노드(도커 컨테이너) 안의 containerd에 직접 시킨다.
node_ctr() { docker exec bluesky-control-plane ctr -n k8s.io task "$@"; }
frozen=""
thaw() {
  [ -z "$frozen" ] || node_ctr resume "$frozen" || echo "이미 없어진 컨테이너: $frozen"
  frozen=""
}
cleanup() {
  thaw
  k delete pod chaos-probe --ignore-not-found --wait=false > /dev/null
  k delete configmap chaos-probe --ignore-not-found > /dev/null
}
trap cleanup EXIT

old=$(cluster currentPrimary)
[ "$(streaming "$old")" = "1" ] || fail "시작 전에 스트리밍 중인 replica가 1개가 아님"
replica=$(k get pod -l "cnpg.io/cluster=$CLUSTER,cnpg.io/instanceRole=replica" \
  -o jsonpath='{.items[0].metadata.name}')
echo "mode: $MODE, primary: $old, replica: $replica"

# 앱 이미지에는 psycopg와 Kafka 클라이언트가 이미 있다. 스크립트만 ConfigMap으로 넣는다.
image=$(k get deploy consumer -o jsonpath='{.spec.template.spec.containers[0].image}')
k create configmap chaos-probe --from-file=probe.py
k apply -f - << YAML
apiVersion: v1
kind: Pod
metadata:
  name: chaos-probe
spec:
  restartPolicy: Never
  enableServiceLinks: false
  containers:
    - name: probe
      image: $image
      imagePullPolicy: IfNotPresent
      command: ["python", "/chaos/probe.py"]
      env:
        - name: DATABASE_URL
          valueFrom:
            secretKeyRef: {name: $CLUSTER-app, key: uri}
      resources:
        requests: {cpu: 10m, memory: 64Mi}
        limits: {memory: 128Mi}
      volumeMounts:
        - {name: script, mountPath: /chaos}
  volumes:
    - name: script
      configMap: {name: chaos-probe}
YAML
k wait --for=condition=Ready pod/chaos-probe --timeout=120s
until k logs chaos-probe | grep -q probe_ready; do sleep 1; done
sleep "$SETTLE_S"

started=$(date +%s)
since_start() { echo "+$(($(date +%s) - started))s"; }
echo "start: $(date -u +%FT%TZ)"
case "$MODE" in
  delete)
    k delete pod "$old" --grace-period=0 --force
    ;;
  freeze)
    frozen=$(k get pod "$old" \
      -o jsonpath='{.status.containerStatuses[?(@.name=="postgres")].containerID}')
    frozen=${frozen#containerd://}
    node_ctr pause "$frozen"
    ;;
  switchover)
    # kubectl cnpg promote와 같은 요청이다. 노드에 플러그인을 설치하지 않으려고 상태를 직접 바꾼다.
    k patch cluster "$CLUSTER" --subresource=status --type=merge -p "{\"status\":{
      \"targetPrimary\":\"$replica\",
      \"targetPrimaryTimestamp\":\"$(date -u +%FT%TZ)\",
      \"phase\":\"Switchover in progress\",
      \"phaseReason\":\"Switching over to $replica\"}}"
    ;;
  *) fail "모르는 방식: $MODE" ;;
esac

until [ "$(cluster currentPrimary)" = "$replica" ]; do
  [ $(($(date +%s) - started)) -lt "$PROMOTE_TIMEOUT_S" ] || fail "새 primary가 생기지 않음"
  sleep 1
done
echo "$(since_start) 새 primary: $replica"

# 새 primary에서 offset이 전진하는지 본다. 데이터와 같은 트랜잭션이라 곧 저장 재개를 뜻한다(ADR-007).
offsets() {
  k exec "$replica" -c postgres -- psql -U postgres -d bluesky -tAc \
    "SELECT sum(next_offset) FROM consumer_offsets"
}
before=$(offsets)
promoted=$(date +%s)
resumed=yes
until [ "$(offsets)" -gt "$before" ]; do
  if [ $(($(date +%s) - promoted)) -gt "$RESUME_TIMEOUT_S" ]; then
    resumed=no
    break
  fi
  sleep 1
done
echo "$(since_start) consumer 저장 재개: $resumed"
[ -z "$frozen" ] || echo "$(since_start) $old 을 녹인다"
thaw

until [ "$(streaming "$replica")" = "1" ]; do
  [ $(($(date +%s) - started)) -lt "$REJOIN_TIMEOUT_S" ] || fail "$old 이 replica로 돌아오지 않음"
  sleep 1
done
echo "$(since_start) $old 이 replica로 복제 시작"

sleep "$SETTLE_S"
k exec chaos-probe -- touch /tmp/stop
until phase=$(k get pod chaos-probe -o jsonpath='{.status.phase}') \
  && { [ "$phase" = Succeeded ] || [ "$phase" = Failed ]; }; do
  sleep 2
done
k logs chaos-probe
echo "== 앱 재시작 횟수 (누적) =="
k get pod -l 'app in (producer,consumer)' \
  -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.containerStatuses[0].restartCount}{"\n"}{end}'
echo "== consumer 로그 (DB 오류) =="
k logs deploy/consumer --since="$(($(date +%s) - started))s" | grep -E 'failed|Traceback|Error' | head -20 || true
[ "$phase" = Succeeded ] || fail "탐침 검사 실패 (위 probe_report 참고)"
[ "$resumed" = yes ] || fail "새 primary가 생겼는데 consumer가 저장을 재개하지 못함"
echo OK
