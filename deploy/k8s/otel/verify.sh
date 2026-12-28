#!/bin/bash
# producer와 consumer의 지표, 노드 디스크 지표가 Collector에 도착하는지 확인한다. CI(kind)에서 돈다.
# 실패하면 0이 아닌 코드로 끝난다.
set -euo pipefail

NS=bluesky
WAIT_S=150 # 앱은 1분마다 보낸다. 두 번 보낼 시간을 준다

fail() {
  echo "FAIL: $*" >&2
  kubectl -n "$NS" logs deploy/otel-collector --tail=50 >&2 || true
  exit 1
}

# 수신기($1: otlp = 앱, host_metrics = 디스크)가 지금까지 받은 지표 값의 수. Collector 이미지에는 셸이 없어 producer 파드의 Python으로 읽는다.
received() {
  kubectl -n "$NS" exec deploy/producer -- python -c '
import sys
import urllib.request
text = urllib.request.urlopen("http://otel-collector:8888/metrics", timeout=5).read().decode()
name = "otelcol_receiver_accepted_metric_points"
label = "receiver=\"" + sys.argv[1] + "\""
print(int(sum(float(l.rsplit(" ", 1)[1]) for l in text.splitlines() if l.startswith(name) and label in l)))' "$1"
}

echo "== Collector가 지표를 받을 때까지 최대 ${WAIT_S}초 기다린다 =="
deadline=$((SECONDS + WAIT_S))
for receiver in otlp host_metrics; do
  until [ "$(received "$receiver")" -gt 0 ]; do
    [ "$SECONDS" -lt "$deadline" ] || fail "${WAIT_S}초 안에 $receiver 지표가 오지 않음"
    sleep 5
  done
  echo "received from $receiver: $(received "$receiver")"
done

# 받은 수만으로는 어느 앱이 보냈는지 모른다. 두 앱 모두 전송을 켰고 실패가 없었는지 로그로 본다.
for app in producer consumer; do
  logs=$(kubectl -n "$NS" logs "deploy/$app")
  grep -q '"event": "metrics_started"' <<< "$logs" || fail "$app: 지표 전송이 꺼져 있음"
  ! grep -i 'exporting metrics' <<< "$logs" || fail "$app: 지표 전송 실패"
done
echo "OK"
