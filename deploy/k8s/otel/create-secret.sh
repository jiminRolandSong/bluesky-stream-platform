#!/bin/bash
# Grafana Cloud 접속 정보를 Secret으로 만들고 Collector를 띄운다. 운영 노드에서 사람이 한 번 실행한다.
# 순서와 토큰 만드는 법: docs/runbooks/grafana-token.md
# 토큰을 바꿀 때도 같은 스크립트를 다시 실행한다.
set -euo pipefail
cd "$(dirname "$0")"

read -rp "OTLP endpoint (https://...grafana.net/otlp): " endpoint
read -rp "Instance ID (숫자): " instance_id
read -rsp "토큰 (glc_..., 화면에 보이지 않음): " token
echo
[[ "$endpoint" == https://*/otlp ]] || { echo "endpoint는 https://로 시작하고 /otlp로 끝나야 한다"; exit 1; }
[[ "$instance_id" =~ ^[0-9]+$ ]] || { echo "Instance ID는 숫자다"; exit 1; }
[ -n "$token" ] || { echo "토큰이 비어 있다"; exit 1; }

# 틀린 토큰을 저장하기 전에 빈 요청을 보내 본다. 인증이 틀리면 401이 온다.
# 토큰을 명령 인자에 넣지 않는다. 인자는 노드의 프로세스 목록에 보인다.
status=$(curl -s -o /dev/null -w '%{http_code}' -X POST -H 'Content-Type: application/json' -d '{}' \
  -K - "$endpoint/v1/metrics" <<< "user = \"$instance_id:$token\"") || true
[ "$status" != 401 ] && [ "$status" != 403 ] && [ "$status" != 000 ] \
  || { echo "Grafana가 거절했거나 닿지 않음 (HTTP $status). Secret을 만들지 않았다."; exit 1; }

auth=$(printf '%s:%s' "$instance_id" "$token" | base64 -w0)
# create를 apply로 넘겨, Secret이 이미 있어도 덮어쓴다.
k3s kubectl -n bluesky create secret generic grafana-otlp --dry-run=client -o yaml \
  --from-env-file=<(printf 'endpoint=%s\nauth=%s\n' "$endpoint" "$auth") | k3s kubectl apply -f -
k3s kubectl apply -k .
# Secret만 바뀌면 파드는 그대로라 새 토큰을 읽지 않는다. 다시 띄운다.
k3s kubectl -n bluesky rollout restart deploy/otel-collector
k3s kubectl -n bluesky rollout status deploy/otel-collector --timeout=180s
