#!/bin/bash
# 매니페스트(kubectl apply -k deploy/k8s)보다 먼저 한 번 설치하는 오퍼레이터. CI(kind)와 운영(k3s)이 같다.
# Cluster 같은 사용자 정의 리소스는 오퍼레이터가 CRD를 등록해야 적용할 수 있어서 순서가 중요하다.
set -euo pipefail

# CloudNativePG 1.31 (ADR-012). 차트 0.30.0이 오퍼레이터 1.31.0을 설치한다.
CNPG_CHART_VERSION=0.30.0

# 다시 실행해도 같은 결과가 되도록 install 대신 upgrade --install을 쓴다.
# --wait: 오퍼레이터와 웹훅이 준비될 때까지 기다린다. 웹훅이 없으면 Cluster 적용이 거부된다.
helm upgrade --install cnpg cloudnative-pg \
  --repo https://cloudnative-pg.github.io/charts \
  --version "$CNPG_CHART_VERSION" \
  --namespace cnpg-system --create-namespace \
  --wait --timeout 5m
