"""producer 지표 (접두사 jetstream_, CLAUDE.md §6).

Prometheus로 가면 카운터에는 _total, 초 단위에는 _seconds가 이름 끝에 붙는다.
"""

import time
from collections.abc import Iterable

from opentelemetry.metrics import CallbackOptions, Observation, get_meter

meter = get_meter("producer")

EVENTS = meter.create_counter(
    "jetstream_events", description="받은 이벤트 수. outcome = event, dlq, skipped"
)
KAFKA_ACKS = meter.create_counter(
    "jetstream_kafka_acks", description="Kafka가 저장했다고 답한 메시지 수. topic별"
)
DISCONNECTS = meter.create_counter(
    "jetstream_disconnects", description="연결이 끊기거나 재연결에 실패한 횟수"
)
GAPS = meter.create_counter(
    "jetstream_gaps", description="되감기 한도를 넘어 유실로 기록한 구간 수 (ADR-003)"
)
CONNECTED = meter.create_gauge("jetstream_connected", description="연결돼 있으면 1, 아니면 0")


def init_counters() -> None:
    """드문 일을 세는 카운터를 0으로 먼저 내보낸다.

    첫 값이 1로 나타나면 Prometheus의 increase()가 늘어난 양을 0으로 봐서 첫 사건을 놓친다.
    """
    for counter in (DISCONNECTS, GAPS):
        counter.add(0)
    EVENTS.add(0, {"outcome": "dlq"})
    CONNECTED.set(0)


def observe_ingestor(ingestor) -> None:
    """내보낼 때마다 그 순간의 값을 읽는 지표."""

    def last_event_age(_options: CallbackOptions) -> Iterable[Observation]:
        # 수신이 멈추면 새 이벤트가 없어도 이 값은 계속 커진다. 그래서 멈춤을 알아챌 수 있다.
        if ingestor.last_event_time_us is not None:
            yield Observation(time.time() - ingestor.last_event_time_us / 1_000_000)

    def pending(_options: CallbackOptions) -> Iterable[Observation]:
        yield Observation(len(ingestor.tracker.pending))

    meter.create_observable_gauge(
        "jetstream_last_event_age",
        [last_event_age],
        unit="s",
        description="마지막으로 받은 이벤트가 몇 초 전 것인지. 실시간보다 뒤처진 정도",
    )
    meter.create_observable_gauge(
        "jetstream_kafka_pending", [pending], description="보냈지만 아직 ack를 못 받은 메시지 수"
    )
