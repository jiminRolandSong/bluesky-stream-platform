#!/bin/bash
# 매니페스트(kubectl apply -k deploy/k8s)보다 먼저 한 번 설치하는 오퍼레이터. CI(kind)와 운영(k3s)이 같다.
# Cluster 같은 사용자 정의 리소스는 오퍼레이터가 CRD를 등록해야 적용할 수 있어서 순서가 중요하다.
set -euo pipefail

# CloudNativePG 1.31 (ADR-012). 차트 0.30.0이 오퍼레이터 1.31.0을 설치한다.
CNPG_CHART_VERSION=0.30.0

# 다시 실행해도 같은 결과가 되도록 install 대신 upgrade --install을 쓴다.
# --wait: 오퍼레이터 파드가 준비될 때까지 기다린다.
helm upgrade --install cnpg cloudnative-pg \
  --repo https://cloudnative-pg.github.io/charts \
  --version "$CNPG_CHART_VERSION" \
  --namespace cnpg-system --create-namespace \
  --wait --timeout 5m

# 파드가 준비돼도 Service 주소가 노드에 퍼지기 전에는 웹훅 연결이 거절돼 Cluster 적용이 실패한다.
# 만들지는 않고 웹훅까지만 거치는 적용(dry-run)이 될 때까지 다시 해 본다.
deadline=$((SECONDS + 60))
until error=$(kubectl apply --dry-run=server -n default -f deploy/k8s/postgres/cluster.yaml 2>&1); do
  [ "$SECONDS" -lt "$deadline" ] || { echo "FAIL: CNPG 웹훅이 응답하지 않음: $error" >&2; exit 1; }
  sleep 2
done
