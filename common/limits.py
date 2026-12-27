"""producer와 consumer가 함께 지키는 메시지 크기 한도.

이벤트 하나가 한도를 넘으면 producer가 그 이벤트에서 매번 종료되어 수집 전체가 멈춘다
(2026-12-26 16:09 UTC에 실제로 멈췄다). 그래서 받을 수 있는 가장 큰 메시지가
끝까지 통과하도록 두 값을 맞춘다.

원본 1바이트는 봉투에서 최대 3바이트가 된다(json.dumps가 é 같은 2바이트 글자를 6바이트로 쓴다).
consumer가 그 봉투를 DLQ에 base64로 담으면 다시 4/3배다. 2MiB x 3 x 4/3 = 8MiB이고 나머지는 여유다.
"""

# Jetstream에서 받는 메시지 하나의 최대 크기. websockets 기본값(1MiB)을 넘는 게시물도 받는다.
WS_MAX_MESSAGE_BYTES = 2 * 1024 * 1024
# Kafka 메시지 하나의 최대 크기. 토픽 설정(deploy/k8s/kafka/create-topics.sh)과 같아야 한다.
KAFKA_MAX_MESSAGE_BYTES = 10 * 1024 * 1024
