"""producer 설정.

숫자 상수는 여기 한곳에 이름을 붙여 둔다 (CLAUDE.md §6). 환경별 값은 환경 변수로 받는다.
"""

import os

from common.limits import KAFKA_MAX_MESSAGE_BYTES

# --- 환경 변수 (배포 매니페스트가 넣는다) ---
JETSTREAM_URL = os.environ.get(
    "JETSTREAM_URL",
    "wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents",
)
# 커서 테이블의 키. seq는 Jetstream 인스턴스마다 달라서 엔드포인트별로 따로 저장한다 (ADR-003).
SOURCE = os.environ.get("JETSTREAM_SOURCE", "us-east")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka-0.kafka.bluesky.svc.cluster.local:9092")
DATABASE_URL = os.environ.get("DATABASE_URL", "")

# --- 수집 범위 (ADR-003, ADR-004) ---
COLLECTIONS = ["app.bsky.feed.post"]
EVENTS_TOPIC = "jetstream.events"
DLQ_TOPIC = "jetstream.dlq"

# 되감기 한도를 넘긴 seq 커서는 HTTP 400(CursorTooOld)으로 거절되고, 같은 값으로는 영영 붙지 못한다.
# 1e15 이상의 커서는 유닉스 마이크로초로 읽힌다. 한도보다 오래된 시각(2001년)을 주면 서버는
# 거절하지 않고 OutdatedCursor를 알린 뒤 보관된 가장 오래된 이벤트부터 보낸다.
OLDEST_KEPT_CURSOR = 10**15

# --- 재연결 백오프 (ADR-003) ---
BACKOFF_INITIAL_S = 1.0
BACKOFF_MAX_S = 60.0
BACKOFF_JITTER = 0.2  # ±20%
STABLE_CONNECTION_S = 60.0  # 이만큼 붙어 있었거나 커서가 전진했으면 대기를 처음 값으로

# --- 수신 속도 (ADR-007 producer 6) ---
# 상한이 없으면 밀린 이벤트를 초당 약 7,900건 받는데 consumer는 초당 약 800건만 저장한다. 그 차이가
# Kafka 보존 상한(파티션당 1GB)을 넘으면 저장 전에 지워진다(2026-12-27에 101,770건).
RECEIVE_MAX_PER_S = 500
# 실시간에도 초당 500건을 넘게 몰릴 때가 있다(2026-12-27 07:00~07:33 UTC에 3번, 최대 91초 지연).
# 이만큼은 상한 없이 바로 받는다. Kafka가 지우기 전에 담는 양(세 파티션 합쳐 약 300만 건)의 약 3%다.
RECEIVE_BURST = 100_000
# 상한에 걸리면 서버의 pong이 밀린 데이터 뒤에 줄을 선다. 기본값(20초)이면 살아 있는 연결을 끊는다.
WS_PING_TIMEOUT_S = 120.0

# --- 커서 저장 주기 (ADR-007) ---
CURSOR_SAVE_INTERVAL_S = 1.0
# 저장 한 번에 DB를 기다리는 최대 시간. 넘기면 연결을 버리고 다음 주기에 새로 붙는다.
CURSOR_SAVE_TIMEOUT_S = 3.0

# --- Kafka producer (CLAUDE.md §4-3) ---
KAFKA_PRODUCER_CONFIG = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "acks": "all",
    "enable.idempotence": True,
    # 50ms 동안 모아서 보낸다. 지연은 조금 늘지만 요청 수가 줄어 fsync(ADR-013) 횟수도 준다.
    "linger.ms": 50,
    # 보내지 못한 메시지를 쌓아 둘 최대 개수. 차면 Jetstream 수신을 멈춘다(ADR-007 producer 5).
    # 4GB 노드에서 메모리가 무한정 늘지 않게 기본값(10만)보다 작게 둔다.
    "queue.buffering.max.messages": 20000,
    # 기본값(1MB)이면 큰 게시물 하나에서 produce()가 예외를 내고 수집이 멈춘다 (common/limits.py).
    "message.max.bytes": KAFKA_MAX_MESSAGE_BYTES,
}
# 버퍼가 찼을 때 Kafka 응답을 기다리는 한 번의 시간
BUFFER_FULL_WAIT_S = 1.0
# 종료할 때 남은 메시지를 보내며 기다리는 최대 시간
SHUTDOWN_FLUSH_S = 30.0
