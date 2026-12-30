#!/bin/bash
# 장애 실험용 kind 클러스터를 처음부터 띄운다. 순서는 ci.yml의 kind 잡과 같고, 검증 단계만 뺐다.
#   bash chaos/kind-up.sh      (저장소 루트에서. kind, helm, docker가 있어야 한다)
set -euo pipefail
NS=bluesky

kind create cluster --name bluesky --wait 120s
bash deploy/k8s/install-operators.sh
kubectl apply -k deploy/k8s
docker build -t bluesky-stream-app:local .
kind load docker-image bluesky-stream-app:local --name bluesky
kubectl -n "$NS" rollout status statefulset/kafka --timeout=300s
kubectl -n "$NS" wait --for=condition=complete job/kafka-topics --timeout=300s
kubectl -n "$NS" wait --for=condition=Ready cluster/pg --timeout=600s

primary=$(kubectl -n "$NS" get cluster pg -o jsonpath='{.status.currentPrimary}')
uri=$(kubectl -n "$NS" get secret pg-app -o jsonpath='{.data.uri}' | base64 -d)
kubectl -n "$NS" cp db "$primary:/run/db" -c postgres
kubectl -n "$NS" exec "$primary" -c postgres -- env DATABASE_URL="$uri" bash /run/db/migrate.sh

kubectl apply -k deploy/k8s/app
kubectl -n "$NS" rollout status deploy/producer --timeout=180s
kubectl -n "$NS" rollout status deploy/consumer --timeout=180s
