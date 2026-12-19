#!/bin/bash
# kubectl apply -k deploy/k8s 뒤에 Kafka가 ADR-006·013대로 떴는지 확인한다. CI(kind)에서 돈다.
# jetstream.dlq에 시험 메시지를 하나 쓰므로 운영 클러스터에서는 돌리지 않는다.
# 실패하면 0이 아닌 코드로 끝난다.
set -euo pipefail

NS=bluesky
BOOTSTRAP="kafka-0.kafka.bluesky.svc.cluster.local:9092"
BIN=/opt/kafka/bin

# 파드 안에서 Kafka CLI를 실행한다. CLI 힙을 작게 잡아 브로커 메모리 상한(1Gi)을 넘지 않게 한다.
# -i: 표준 입력을 넘긴다(console-producer가 echo로 받은 메시지를 읽는다).
kafka_exec() {
  kubectl -n "$NS" exec -i kafka-0 -- env KAFKA_HEAP_OPTS=-Xmx128m "$@"
}

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

echo "== 토픽 파티션 수 =="
# 브로커가 막 재시작했으면 포트가 열린 뒤에도 메타데이터를 불러오는 데 몇 초 걸린다.
# 최대 60초 동안 두 토픽이 보일 때까지 다시 묻는다. 그래도 없으면 아래 검사가 실패한다.
for _ in $(seq 12); do
  describe=$(kafka_exec "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" \
    --describe --topic 'jetstream\..*' 2> /dev/null || true)
  grep -q "Topic: jetstream.dlq" <<< "$describe" && break
  sleep 5
done
echo "$describe"
grep -q "Topic: jetstream.events.*PartitionCount: 3" <<< "$describe" || fail "jetstream.events 파티션 3 아님"
grep -q "Topic: jetstream.dlq.*PartitionCount: 1" <<< "$describe" || fail "jetstream.dlq 파티션 1 아님"

echo "== 토픽 설정 =="
for topic in jetstream.events jetstream.dlq; do
  configs=$(kafka_exec "$BIN/kafka-configs.sh" --bootstrap-server "$BOOTSTRAP" \
    --describe --entity-type topics --entity-name "$topic")
  echo "$configs"
  grep -q "flush.messages=1" <<< "$configs" || fail "$topic flush.messages=1 없음"
done

echo "== 브로커 설정: 토픽 자동 생성 금지 =="
broker=$(kafka_exec "$BIN/kafka-configs.sh" --bootstrap-server "$BOOTSTRAP" \
  --describe --entity-type brokers --entity-name 1 --all)
grep -q "auto.create.topics.enable=false" <<< "$broker" || fail "auto.create.topics.enable=false 아님"

echo "== 보내고 받기 (acks=all) =="
marker="verify-$(date +%s)"
echo "$marker" | kafka_exec "$BIN/kafka-console-producer.sh" --bootstrap-server "$BOOTSTRAP" \
  --topic jetstream.dlq --command-property acks=all
received=$(kafka_exec "$BIN/kafka-console-consumer.sh" --bootstrap-server "$BOOTSTRAP" \
  --topic jetstream.dlq --from-beginning --timeout-ms 15000 2> /dev/null || true)
grep -qx "$marker" <<< "$received" || fail "보낸 메시지를 받지 못함"

# Phase 1 완료 기준의 메모리 실측 자료. 판정하지 않고 기록만 한다.
echo "== 메모리 (cgroup, 바이트) =="
kubectl -n "$NS" exec kafka-0 -- sh -c \
  'cat /sys/fs/cgroup/memory.current 2> /dev/null || cat /sys/fs/cgroup/memory/memory.usage_in_bytes'

echo "OK"
