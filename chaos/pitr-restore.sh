#!/bin/bash
# 빈 서버에서 S3 백업만으로 DB를 특정 시각까지 복구하고 단계별 시간을 잰다 (Phase 5).
#   sudo bash chaos/pitr-restore.sh 2027-01-06T03:00:00Z
# infra/terraform/restore가 만든 임시 서버에서만 실행한다. 절차: docs/runbooks/pitr-rehearsal.md
set -euo pipefail

TARGET=${1:?복구할 시각 (예: 2027-01-06T03:00:00Z)}
RESTORE_TIMEOUT_S=7200
LOG=/var/log/pitr-recovery.log
cd "$(dirname "$0")/.."

fail() { echo "FAIL: $*" >&2; exit 1; }
k() { k3s kubectl "$@"; }
[[ "$TARGET" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]] || fail "시각은 UTC로, 끝에 Z"

# RTO는 서버가 켜진 순간부터 센다. 장애를 알아채고 terraform을 실행하는 시간은 들어 있지 않다.
booted=$(date -d "$(uptime -s)" +%s)
step() { echo "== +$(($(date +%s) - booted))s $*"; }

for _ in $(seq 1 60); do
  k get --raw /readyz > /dev/null 2>&1 && break
  sleep 5
done
k get --raw /readyz > /dev/null || fail "k3s가 뜨지 않음 (/var/log/cloud-init-output.log)"
# 운영 노드에는 pg 클러스터가 있다. 거기서 잘못 실행하면 여기서 멈춘다.
if k -n bluesky get cluster pg > /dev/null 2>&1; then
  fail "운영 클러스터 pg가 있는 서버다. 임시 서버에서 실행한다"
fi
step "k3s 준비됨"

# 오퍼레이터 설치 순서는 deploy/node-deploy.sh와 같다.
wait_chart() {
  for _ in $(seq 1 60); do
    k -n kube-system get job "helm-install-$1" > /dev/null 2>&1 && break
    sleep 2
  done
  k -n kube-system wait --for=condition=complete "job/helm-install-$1" --timeout=600s
}
k apply -f deploy/k3s/operators/cert-manager.yaml
wait_chart cert-manager
k -n cert-manager wait --for=condition=Available deploy --all --timeout=300s
k apply -f deploy/k3s/operators/cnpg.yaml -f deploy/k3s/operators/barman-cloud.yaml
wait_chart cnpg
wait_chart barman-cloud
k -n cnpg-system wait --for=condition=Available deploy --all --timeout=300s
step "오퍼레이터 준비됨"

# 계정 ID는 인스턴스 메타데이터에서 읽는다. 저장소에 쓰지 않는다.
token=$(curl -sf -X PUT -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' http://169.254.169.254/latest/api/token)
account=$(curl -sf -H "X-aws-ec2-metadata-token: $token" \
  http://169.254.169.254/latest/dynamic/instance-identity/document | grep -oP '"accountId"\s*:\s*"\K[0-9]+')
k apply -f deploy/k8s/namespace.yaml
sed -e "s/ACCOUNT_ID/$account/" -e "s/TARGET_TIME/$TARGET/" deploy/restore/cluster.yaml | k apply -f -
step "복구 시작, 목표 시각 $TARGET"

deadline=$(($(date +%s) + RESTORE_TIMEOUT_S))
# 복구 Job의 로그를 남긴다. 베이스 백업과 WAL 재생에 각각 얼마나 걸렸는지 여기서 읽는다.
# Job이 끝나면 오퍼레이터가 파드를 지울 수 있어서, 도는 동안 따라가며 저장한다.
until k -n bluesky get pod -l cnpg.io/cluster=pg-restore,cnpg.io/jobRole=full-recovery -o name | grep -q .; do
  [ $(($(date +%s) - deadline + RESTORE_TIMEOUT_S)) -lt 300 ] || fail "복구 Job이 생기지 않음"
  sleep 2
done
recovery_pod=$(k -n bluesky get pod -l cnpg.io/cluster=pg-restore,cnpg.io/jobRole=full-recovery -o name | head -1)
k -n bluesky wait --for=condition=Initialized "$recovery_pod" --timeout=600s
(until k -n bluesky logs -f "$recovery_pod" --all-containers; do sleep 2; done) > "$LOG" 2> /dev/null &
follower=$!
trap 'kill "$follower" 2> /dev/null || true' EXIT

until k -n bluesky get pod -l cnpg.io/cluster=pg-restore,cnpg.io/podRole=instance -o name | grep -q .; do
  [ "$(date +%s)" -lt "$deadline" ] || fail "복구가 끝나지 않음"
  sleep 5
done
step "복구 Job 끝남 (로그: $LOG)"
k -n bluesky wait --for=condition=Ready cluster/pg-restore --timeout="${RESTORE_TIMEOUT_S}s"
step "DB 준비됨 (읽기·쓰기 가능)"

k -n bluesky exec -i pg-restore-1 -c postgres -- psql -U postgres -d bluesky -v ON_ERROR_STOP=1 \
  -v target="$TARGET" < chaos/pitr-check.sql
df -h / | tail -1
step "끝"
