#!/bin/bash
# producer·consumer를 띄운 뒤 실제 Jetstream 이벤트가 DB까지 들어오는지 확인한다. CI(kind)에서 돈다.
# 실패하면 0이 아닌 코드로 끝난다.
set -euo pipefail

NS=bluesky
MIN_EVENTS=50   # 이만큼 들어오면 경로가 살아 있다고 본다
WAIT_S=180      # 최대 대기 시간

primary=$(kubectl -n "$NS" get pod -l cnpg.io/cluster=pg,cnpg.io/instanceRole=primary \
  -o jsonpath='{.items[0].metadata.name}')

# primary 안에서 슈퍼유저로 SQL 한 줄을 실행하고 값만 돌려받는다.
sql() {
  kubectl -n "$NS" exec "$primary" -c postgres -- psql -U postgres -d bluesky -tAc "$1"
}

fail() {
  echo "FAIL: $*" >&2
  kubectl -n "$NS" logs deploy/producer --tail=50 >&2 || true
  kubectl -n "$NS" logs deploy/consumer --tail=50 >&2 || true
  exit 1
}

echo "== post_events가 ${MIN_EVENTS}행 이상 될 때까지 최대 ${WAIT_S}초 기다린다 =="
deadline=$((SECONDS + WAIT_S))
until [ "$(sql 'SELECT count(*) FROM post_events')" -ge "$MIN_EVENTS" ]; do
  [ "$SECONDS" -lt "$deadline" ] || fail "${WAIT_S}초 안에 이벤트가 ${MIN_EVENTS}행 들어오지 않음"
  sleep 5
done

echo "== 결과 =="
sql "SELECT operation, count(*) FROM post_events GROUP BY 1 ORDER BY 1"
sql "SELECT source, cursor_seq, updated_at FROM ingest_cursor"
sql "SELECT topic, partition, next_offset FROM consumer_offsets ORDER BY partition"
sql "SELECT kind, count(*) FROM account_events GROUP BY 1"
sql "SELECT uri, rev, rev_time, langs, hashtags FROM post_events ORDER BY inserted_at DESC LIMIT 3"

# 커서와 offset이 저장되고 있어야 한다 (ADR-007).
[ "$(sql 'SELECT count(*) FROM ingest_cursor')" -ge 1 ] || fail "ingest_cursor가 비어 있음"
[ "$(sql 'SELECT count(*) FROM consumer_offsets')" -ge 1 ] || fail "consumer_offsets가 비어 있음"

# 롤업은 새로 들어간 행만 센다: 합계가 이벤트 수와 같아야 한다 (CLAUDE.md §4-1).
# 두 값을 한 SQL 문으로 읽는다. 문 하나는 스냅샷 하나를 보므로, consumer가 그사이 배치를
# 커밋해도 두 값이 같은 시점이다. (따로 읽었을 때 2026-12-20 PR #18 CI에서 176 vs 221로 거짓 실패)
read -r events rollup < <(sql "SELECT (SELECT count(*) FROM post_events),
                                      (SELECT coalesce(sum(events), 0) FROM post_counts_minute)" | tr '|' ' ')
[ "$events" = "$rollup" ] || fail "롤업 합계($rollup)가 이벤트 수($events)와 다름"

# DLQ: 개수와 첫 메시지를 기록만 한다. 형식이 크게 어긋나면 위의 이벤트 수 검사가 실패한다.
echo "== DLQ =="
kubectl -n "$NS" exec kafka-0 -- env KAFKA_HEAP_OPTS=-Xmx128m /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server kafka-0.kafka.bluesky.svc.cluster.local:9092 --topic 'jetstream\..*'
# 사유만 뽑아 본다. 원본(base64)은 길어서 출력하지 않는다.
echo "== DLQ 사유 (최대 20건) =="
kubectl -n "$NS" exec kafka-0 -- env KAFKA_HEAP_OPTS=-Xmx128m /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-0.kafka.bluesky.svc.cluster.local:9092 --topic jetstream.dlq \
  --from-beginning --max-messages 20 --timeout-ms 15000 2>/dev/null \
  | grep -o '"stage": "[a-z]*", "reason": "[^"]*"' || echo "(없음)"
echo "OK"
