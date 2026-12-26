"""측정 스크립트 설정 (ADR-004 likes 실측, ADR-008 rev 비교).

Jetstream을 읽어 세기만 한다. Kafka와 DB에는 아무것도 쓰지 않는다.
"""

JETSTREAM_PATH = "/xrpc/network.bsky.jetstream.subscribeEvents"
EAST_URL = f"wss://jetstream.us-east.bsky.network{JETSTREAM_PATH}"
WEST_URL = f"wss://jetstream.us-west.bsky.network{JETSTREAM_PATH}"

POST = "app.bsky.feed.post"
LIKE = "app.bsky.feed.like"

# --- rev 비교 ---
COMPARE_WINDOW_S = 600
# 창의 처음과 끝 1분은 "한쪽에만 있음" 계산에서 뺀다. 두 지역의 이벤트 시각이 조금 달라
# 창 가장자리 이벤트는 한쪽에만 들어올 수 있기 때문이다.
COMPARE_EDGE_S = 60
COMPARE_SEEK_TOLERANCE_S = 30
COMPARE_EXAMPLES = 5  # 한쪽에만 있는 이벤트를 지역마다 이만큼 로그에 보인다

# --- 양 측정: 되감기 한도(36시간) 안쪽을 일정한 간격으로 표본 측정한다 ---
SAMPLE_SPAN_S = 35 * 3600
SAMPLE_EVERY_S = 1800
SAMPLE_LENGTH_S = 120
SAMPLE_PARALLEL = 4  # 공개 서버에 부담을 주지 않게 동시에 여는 연결 수를 묶는다
SEEK_TOLERANCE_S = 300  # 목표 시각에서 이만큼 안이면 그 자리에서 잰다
SEEK_MAX_TRIES = 15
SEEK_FIRST_STEP = 1_000_000  # 두 번째 기준점을 찾으러 현재에서 뒤로 가는 seq 수
RECEIVE_TIMEOUT_S = 30
# 연결이 실패하면 그 표본이나 비교 구간을 처음부터 다시 잰다. 이어서 재면 겹치거나 빠질 수 있다.
MEASURE_MAX_TRIES = 5
MEASURE_RETRY_WAIT_S = 10
