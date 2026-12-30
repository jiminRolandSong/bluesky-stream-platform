"""consumer 설정.

숫자 상수는 여기 한곳에 이름을 붙여 둔다 (CLAUDE.md §6). 환경별 값은 환경 변수로 받는다.
"""

import os

from common.limits import KAFKA_MAX_MESSAGE_BYTES

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka-0.kafka.bluesky.svc.cluster.local:9092")
DATABASE_URL = os.environ.get("DATABASE_URL", "")

EVENTS_TOPIC = "jetstream.events"
DLQ_TOPIC = "jetstream.dlq"

# --- 배치 (ADR-007 consumer 1): 최대 500건 또는 1초 ---
BATCH_MAX_MESSAGES = 500
BATCH_MAX_WAIT_S = 1.0

# --- DB 재연결 대기 (failover 중 등) ---
DB_RETRY_WAIT_S = 2.0
# 접속 한 번에 기다리는 최대 시간. 정하지 않으면 psycopg는 130초를 기다린다.
# primary 파드가 사라진 직후 옛 주소로 붙으면 답이 없어서, 새 primary가 떠도 그동안 저장이 멈춘다
# (2026-12-30 CI에서 139초).
DB_CONNECT_TIMEOUT_S = 3
# DLQ 메시지가 Kafka에 들어갈 때까지 기다리는 최대 시간. 넘기면 배치를 커밋하지 않는다.
DLQ_FLUSH_TIMEOUT_S = 30.0
# lag를 재려고 브로커에 마지막 offset을 물을 때 기다리는 최대 시간
WATERMARK_TIMEOUT_S = 3.0

# --- Kafka에서 미리 받아 두는 양 ---
# librdkafka는 처리하기 전 메시지를 이 크기까지 메모리에 쌓는다. 기본값은 64MB라,
# 밀린 메시지가 많으면 파드 메모리 한도(deploy/k8s/app/consumer.yaml)를 넘겨 OOMKilled가 반복된다
# (2026-12-20~23 운영에서 재시작 994번). 배치 500건은 1MB가 안 되므로 8MB면 충분하다.
PREFETCH_MAX_KBYTES = 8192

# consumer가 갑자기 죽으면 브로커는 이 시간이 지나야 파티션을 새 consumer에 준다. 기본값 45초로는
# 신선도 목표 30초(ADR-015)를 넘는다. 살아 있다는 신호(3초마다)는 librdkafka의 별도 스레드가 보내서,
# DB를 오래 기다려도 이 시간에 걸리지 않는다.
KAFKA_SESSION_TIMEOUT_MS = 10_000

KAFKA_CONSUMER_CONFIG = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "bluesky-consumer",
    # Kafka 쪽 offset 자동 커밋은 끈다 (CLAUDE.md §4-3). 진짜 위치는 DB의 consumer_offsets다.
    "enable.auto.commit": False,
    "session.timeout.ms": KAFKA_SESSION_TIMEOUT_MS,
    # DB에 offset이 없는 파티션(처음 시작)은 처음부터 읽는다.
    "auto.offset.reset": "earliest",
    "queued.max.messages.kbytes": PREFETCH_MAX_KBYTES,
}

KAFKA_DLQ_PRODUCER_CONFIG = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "acks": "all",
    "enable.idempotence": True,
    "message.max.bytes": KAFKA_MAX_MESSAGE_BYTES,
}
