#!/bin/bash
# ADR-006의 토픽 2개를 만들고 설정을 선언한 값으로 맞춘다. 몇 번을 돌려도 결과가 같다 (ADR-013).
set -euo pipefail

BOOTSTRAP="kafka-0.kafka.bluesky.svc.cluster.local:9092"
BIN=/opt/kafka/bin

# 보존 기간과 크기 (ADR-006). retention.bytes는 파티션 하나당 상한이다.
HOUR_MS=3600000
EVENTS_RETENTION_MS=$((24 * HOUR_MS))
EVENTS_RETENTION_BYTES=1073741824
DLQ_RETENTION_MS=$((7 * 24 * HOUR_MS))
# 메시지 하나의 최대 크기. common/limits.py의 KAFKA_MAX_MESSAGE_BYTES와 같아야 한다.
MAX_MESSAGE_BYTES=10485760

# 브로커가 준비될 때까지 기다린다. Job이 브로커보다 먼저 뜰 수 있다.
until "$BIN/kafka-broker-api-versions.sh" --bootstrap-server "$BOOTSTRAP" > /dev/null 2>&1; do
  echo "waiting for broker at $BOOTSTRAP"
  sleep 5
done

# 이름, 파티션 수, 설정(쉼표로 구분)을 받아 토픽을 맞춘다.
# --create --if-not-exists는 이미 있는 토픽의 설정을 바꾸지 않으므로, --alter로 매번 다시 적용한다.
# flush.messages=1: 디스크에 fsync한 뒤 ack한다. 복제 계수 1에서 조용한 유실을 막는다 (ADR-013 근거 3).
ensure_topic() {
  local name=$1 partitions=$2 configs=$3
  "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor 1
  "$BIN/kafka-configs.sh" --bootstrap-server "$BOOTSTRAP" --alter \
    --entity-type topics --entity-name "$name" --add-config "$configs"
}

ensure_topic jetstream.events 3 \
  "retention.ms=$EVENTS_RETENTION_MS,retention.bytes=$EVENTS_RETENTION_BYTES,flush.messages=1,max.message.bytes=$MAX_MESSAGE_BYTES"
ensure_topic jetstream.dlq 1 \
  "retention.ms=$DLQ_RETENTION_MS,flush.messages=1,max.message.bytes=$MAX_MESSAGE_BYTES"

"$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe --topic 'jetstream\..*'
