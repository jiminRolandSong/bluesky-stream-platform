"""측정 도구 설정 (ADR-004 likes 실측, ADR-008 rev 비교).

이 도구는 Jetstream을 읽어 세기만 한다. Kafka와 DB에는 아무것도 쓰지 않는다 (ADR-004).
결과는 1시간마다 JSON 한 줄(로그와 파일)과 OTel 지표로 남는다.
"""

import os

# 결과를 덧붙일 파일. 노드가 자주 회수돼 파드 로그는 금방 사라지므로 PVC에 따로 남긴다.
# 비어 있으면 로그로만 남긴다.
RESULTS_FILE = os.environ.get("METER_RESULTS_FILE", "")

JETSTREAM_PATH = "/xrpc/network.bsky.jetstream.subscribeEvents"
EAST_URL = f"wss://jetstream.us-east.bsky.network{JETSTREAM_PATH}"
WEST_URL = f"wss://jetstream.us-west.bsky.network{JETSTREAM_PATH}"

POST = "app.bsky.feed.post"
LIKE = "app.bsky.feed.like"
# 양을 세는 연결이 받는 컬렉션. 게시물도 같은 연결로 받아야 두 값을 같은 조건에서 비교할 수 있다.
COUNT_COLLECTIONS = [POST, LIKE]

# 1시간마다 그동안 센 값을 로그로 남기고 0부터 다시 센다.
REPORT_INTERVAL_S = 3600
# rev 비교: 6시간마다 10분 동안 두 지역의 게시물을 함께 받는다.
COMPARE_EVERY_S = 6 * 3600
COMPARE_WINDOW_S = 600
# 창의 처음과 끝 1분은 "한쪽에만 있음" 계산에서 뺀다. 두 연결이 붙은 시각이 달라
# 창 가장자리 이벤트는 한쪽에만 들어오는 것이 정상이기 때문이다.
COMPARE_EDGE_S = 60
