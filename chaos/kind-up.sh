#!/bin/bash
# 장애 실험용 kind 클러스터를 처음부터 띄운다. 순서는 ci.yml의 kind 잡과 같고, 검증 단계만 뺐다.
#   bash chaos/kind-up.sh      (저장소 루트에서. kind, helm, docker가 있어야 한다)
# RUNTIME=k3s면 kind 대신 운영과 같은 k3s를 이 컴퓨터에 설치한다. CI 러너에서만 쓴다.
# 운영에서 돌릴 시나리오를 같은 컨테이너 런타임과 방화벽 위에서 먼저 시험하기 위해서다.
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
if [ "${RUNTIME:-kind}" = k3s ]; then
  # 버전과 설정은 운영 노드와 같다 (infra/terraform/main의 k3s_version, node-user-data.sh.tftpl).
  curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION=v1.36.8+k3s1 sh -s - server \
    --disable traefik --disable servicelb --write-kubeconfig-mode 644
  export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
  until kubectl wait --for=condition=Ready node --all --timeout=120s; do sleep 2; done
else
  kind create cluster --name bluesky --wait 120s "${config[@]}"
fi
bash deploy/k8s/install-operators.sh
kubectl apply -k deploy/k8s
docker build -t bluesky-stream-app:local .
if [ "${RUNTIME:-kind}" = k3s ]; then
  docker save bluesky-stream-app:local | sudo k3s ctr images import -
else
  kind load docker-image bluesky-stream-app:local --name bluesky
fi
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
