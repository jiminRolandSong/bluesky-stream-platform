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

# helm-controller는 HelmChart마다 kube-system에 helm-install-<이름> Job을 만들어 차트를 설치한다.
# Job이 생길 때까지 기다린 뒤 끝날 때까지 기다린다. 이름으로 기다리면 차트 안의 Deployment 이름을 몰라도 된다.
wait_chart() {
  local name=$1
  for _ in $(seq 1 60); do
    kubectl -n kube-system get job "helm-install-$name" >/dev/null 2>&1 && break
    sleep 5
  done
  kubectl -n kube-system wait --for=condition=complete "job/helm-install-$name" --timeout=600s
}

# 1) cert-manager. 플러그인 차트가 Certificate·Issuer를 만들므로 그 CRD와 웹훅이 먼저 준비돼야 한다.
step "cert-manager"
kubectl apply -f deploy/k3s/operators/cert-manager.yaml
wait_chart cert-manager
kubectl -n cert-manager wait --for=condition=Available deploy --all --timeout=300s

# 2) CloudNativePG 오퍼레이터와 Barman Cloud 플러그인. 웹훅이 준비돼야 Cluster 적용이 거부되지 않는다.
step "cnpg operator + barman-cloud plugin"
kubectl apply -f deploy/k3s/operators/cnpg.yaml -f deploy/k3s/operators/barman-cloud.yaml
wait_chart cnpg
wait_chart barman-cloud
kubectl -n cnpg-system wait --for=condition=Available deploy --all --timeout=300s

# 3) Kafka, PostgreSQL(+ S3 백업 설정). k3s 기본 StorageClass(local-path)가 데이터 볼륨에 PVC를 만든다.
step "kafka + postgres + backup"
# 끝난 토픽 Job은 apply해도 다시 돌지 않는다. 지워서 바뀐 토픽 설정이 앱보다 먼저 적용되게 한다.
# 스크립트가 멱등이고 토픽과 메시지는 지우지 않는다.
kubectl -n bluesky delete job kafka-topics --ignore-not-found
kubectl apply -k deploy/k3s
kubectl -n bluesky rollout status statefulset/kafka --timeout=600s
kubectl -n bluesky wait --for=condition=complete job/kafka-topics --timeout=300s
kubectl -n bluesky wait --for=condition=Ready cluster/pg --timeout=900s

# 4) 마이그레이션. primary 파드 안에서 앱 계정으로 실행한다(CI와 같은 방식, 이유는 ci.yml 주석).
# 비밀번호가 담긴 uri는 출력하지 않는다.
step "migrations"
primary=$(kubectl -n bluesky get pod -l cnpg.io/cluster=pg,cnpg.io/instanceRole=primary \
  -o jsonpath='{.items[0].metadata.name}')
uri=$(kubectl -n bluesky get secret pg-app -o jsonpath='{.data.uri}' | base64 -d)
kubectl -n bluesky exec "$primary" -c postgres -- rm -rf /run/db
kubectl -n bluesky cp db "$primary:/run/db" -c postgres
kubectl -n bluesky exec "$primary" -c postgres -- env DATABASE_URL="$uri" bash /run/db/migrate.sh

# 5) OTel Collector. Grafana 토큰 Secret은 사람이 한 번 만든다(docs/runbooks/grafana-token.md).
# 아직 없으면 건너뛴다. 관측이 준비되지 않았다고 앱 배포까지 막지 않는다.
step "otel collector"
if kubectl -n bluesky get secret grafana-otlp >/dev/null 2>&1; then
  kubectl apply -k deploy/k8s/otel
  kubectl -n bluesky rollout status deploy/otel-collector --timeout=180s
else
  echo "SKIP: Secret grafana-otlp가 없음. docs/runbooks/grafana-token.md 대로 만든다."
fi

# 6) producer·consumer. producer는 Recreate라 옛 파드가 멈춘 뒤 새 파드가 뜬다(커서를 둘이 동시에 쓰지 않게).
step "app"
kubectl apply -k deploy/k8s/app
kubectl -n bluesky rollout status deploy/producer --timeout=300s
kubectl -n bluesky rollout status deploy/consumer --timeout=300s

step "done"
kubectl -n bluesky get pods -o wide
# 백업 상태는 배포 성공 조건이 아니다(첫 베이스 백업은 몇 분 걸린다). 확인용으로만 출력한다.
kubectl -n bluesky get backups.postgresql.cnpg.io || true
