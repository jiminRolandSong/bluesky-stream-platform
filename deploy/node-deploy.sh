#!/bin/bash
# 운영 노드(k3s)에서 SSM 명령으로 실행되는 배포 스크립트 (ADR-014).
# 배포 묶음을 푼 디렉터리의 deploy/node-deploy.sh로 실행된다. 이미지 태그는 묶음을 만들 때 이미 박혀 있다.
# 순서는 Phase 1 CI(kind)와 같다. 앞 단계가 준비되기 전에 다음 단계를 적용하면
# CRD가 없어 거부되거나(오퍼레이터 → Cluster), 테이블이 없어 재시작을 반복한다(마이그레이션 → 앱).
# 여러 번 실행해도 결과가 같다: apply와 마이그레이션 모두 멱등이다.
set -euo pipefail

cd "$(dirname "$0")/.."
kubectl() { k3s kubectl "$@"; }

step() { echo "== $(date -u +%H:%M:%S) $*"; }

# 1) CloudNativePG 오퍼레이터. helm-controller가 비동기로 설치하므로 Deployment가 생길 때까지 기다린다.
step "operator"
kubectl apply -f deploy/k8s/k3s/cnpg-operator.yaml
for _ in $(seq 1 60); do
  kubectl -n cnpg-system get deploy/cnpg-cloudnative-pg >/dev/null 2>&1 && break
  sleep 5
done
# 웹훅이 준비돼야 Cluster 적용이 거부되지 않는다.
kubectl -n cnpg-system rollout status deploy/cnpg-cloudnative-pg --timeout=300s

# 2) Kafka와 PostgreSQL. k3s 기본 StorageClass(local-path)가 데이터 볼륨에 PVC를 만든다.
step "kafka + postgres"
kubectl apply -k deploy/k8s
kubectl -n bluesky rollout status statefulset/kafka --timeout=600s
kubectl -n bluesky wait --for=condition=complete job/kafka-topics --timeout=300s
kubectl -n bluesky wait --for=condition=Ready cluster/pg --timeout=900s

# 3) 마이그레이션. primary 파드 안에서 앱 계정으로 실행한다(CI와 같은 방식, 이유는 ci.yml 주석).
# 비밀번호가 담긴 uri는 출력하지 않는다.
step "migrations"
primary=$(kubectl -n bluesky get pod -l cnpg.io/cluster=pg,cnpg.io/instanceRole=primary \
  -o jsonpath='{.items[0].metadata.name}')
uri=$(kubectl -n bluesky get secret pg-app -o jsonpath='{.data.uri}' | base64 -d)
kubectl -n bluesky exec "$primary" -c postgres -- rm -rf /run/db
kubectl -n bluesky cp db "$primary:/run/db" -c postgres
kubectl -n bluesky exec "$primary" -c postgres -- env DATABASE_URL="$uri" bash /run/db/migrate.sh

# 4) producer·consumer. producer는 Recreate라 옛 파드가 멈춘 뒤 새 파드가 뜬다(커서를 둘이 동시에 쓰지 않게).
step "app"
kubectl apply -k deploy/k8s/app
kubectl -n bluesky rollout status deploy/producer --timeout=300s
kubectl -n bluesky rollout status deploy/consumer --timeout=300s

step "done"
kubectl -n bluesky get pods -o wide
