#!/bin/bash
# 장애 실험용 kind 클러스터를 처음부터 띄운다. 순서는 ci.yml의 kind 잡과 같고, 검증 단계만 뺐다.
#   bash chaos/kind-up.sh      (저장소 루트에서. kind, helm, docker가 있어야 한다)
set -euo pipefail
NS=bluesky

config=()
if [ "${SCENARIO:-}" = disk-full ]; then
  # 운영처럼 DB와 Kafka가 크기가 정해진 ext4 디스크 하나를 함께 쓰게 한다. 제한이 없으면 러너의 디스크를 채우게 된다.
  # tmpfs로 대신하면 안 된다. 파일이 그 파드의 메모리로 계산돼, 데이터가 쌓이면 DB가 메모리 한도로 죽는다.
  disk=$(mktemp -d)
  truncate -s 4G "$disk/data.img"
  mkfs.ext4 -q -m 0 "$disk/data.img"
  mkdir "$disk/data"
  sudo mount -o loop "$disk/data.img" "$disk/data"
  cat > "$disk/kind.yaml" << YAML
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
    extraMounts:
      - {hostPath: $disk/data, containerPath: /var/local-path-provisioner}
YAML
  config=(--config "$disk/kind.yaml")
fi
kind create cluster --name bluesky --wait 120s "${config[@]}"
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
