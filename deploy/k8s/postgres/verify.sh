#!/bin/bash
# kubectl apply -k deploy/k8s 뒤에 PostgreSQL 클러스터가 ADR-002·012대로 떴는지 확인한다. CI(kind)에서 돈다.
# 실패하면 0이 아닌 코드로 끝난다.
set -euo pipefail

NS=bluesky
CLUSTER=pg

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

# 지금 primary인 파드 이름. failover 뒤에는 바뀌므로 매번 레이블로 찾는다.
primary=$(kubectl -n "$NS" get pod -l "cnpg.io/cluster=$CLUSTER,cnpg.io/instanceRole=primary" \
  -o jsonpath='{.items[0].metadata.name}')
[ -n "$primary" ] || fail "primary 파드를 찾지 못함"
echo "primary: $primary"

# primary 안에서 postgres 슈퍼유저로 SQL 한 줄을 실행하고 값만 돌려받는다.
psql_primary() {
  kubectl -n "$NS" exec "$primary" -c postgres -- psql -U postgres -d bluesky -tAc "$1"
}

echo "== 버전 =="
major=$(psql_primary "SHOW server_version_num" | cut -c1-2)
psql_primary "SELECT version()"
[ "$major" = "19" ] || fail "PostgreSQL 19가 아님 ($major)"

echo "== 복제: replica 1개가 스트리밍 중이어야 한다 =="
streaming=$(psql_primary "SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming'")
psql_primary "SELECT application_name, state, sync_state FROM pg_stat_replication"
[ "$streaming" = "1" ] || fail "스트리밍 중인 replica 수가 1이 아님 ($streaming)"

echo "== 앱 계정으로 쓰기 =="
# 오퍼레이터가 만든 Service pg-rw(항상 primary)와 Secret pg-app의 비밀번호로 접속한다.
# 앱이 실제로 쓰는 경로와 같은지 확인하는 것이다.
uri=$(kubectl -n "$NS" get secret "$CLUSTER-app" -o jsonpath='{.data.uri}' | base64 -d)
kubectl -n "$NS" exec "$primary" -c postgres -- psql "$uri" -v ON_ERROR_STOP=1 -tAc \
  "CREATE TEMP TABLE verify_probe (id int); INSERT INTO verify_probe VALUES (1); SELECT count(*) FROM verify_probe" \
  | grep -qx 1 || fail "앱 계정으로 쓰기 실패"

# Phase 1 완료 기준의 메모리 실측 자료. 판정하지 않고 기록만 한다.
echo "== 메모리 (cgroup, 바이트) =="
for pod in $(kubectl -n "$NS" get pod -l "cnpg.io/cluster=$CLUSTER" -o jsonpath='{.items[*].metadata.name}'); do
  echo -n "$pod: "
  kubectl -n "$NS" exec "$pod" -c postgres -- sh -c \
    'cat /sys/fs/cgroup/memory.current 2> /dev/null || cat /sys/fs/cgroup/memory/memory.usage_in_bytes'
done

echo "OK"
