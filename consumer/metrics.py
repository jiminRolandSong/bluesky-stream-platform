"""consumer 지표 (접두사 consumer_, CLAUDE.md §6).

Prometheus로 가면 카운터에는 _total, 초 단위에는 _seconds가 이름 끝에 붙는다.
"""

import time
from collections.abc import Iterable

from confluent_kafka import KafkaException, TopicPartition
from opentelemetry.metrics import CallbackOptions, Observation, get_meter

from common.jsonlog import log
from consumer.batch import BatchResult
from consumer.config import EVENTS_TOPIC, WATERMARK_TIMEOUT_S

# 히스토그램 구간 경계(초). SLO 기준값이 경계에 있어야 "30초 안에 저장된 비율"을 정확히 센다.
FRESHNESS_BUCKETS_S = [1, 2, 5, 10, 30, 60, 300, 1800, 3600, 21600, 86400]
BATCH_BUCKETS_S = [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30]

meter = get_meter("consumer")

EVENTS = meter.create_counter(
    "consumer_events", description="커밋한 메시지 수. outcome = inserted, duplicate, account, dlq"
)
LOST_MESSAGES = meter.create_counter(
    "consumer_lost_messages", description="읽기 전에 Kafka에서 지워져 ingest_gaps에 남긴 메시지 수. Kafka가 새로 만들어졌으면 파티션마다 1"
)
BATCH_FAILURES = meter.create_counter(
    "consumer_batch_failures", description="롤백하고 다시 읽은 배치 수"
)
BATCH_DURATION = meter.create_histogram(
    "consumer_batch_duration",
    unit="s",
    description="배치 하나를 커밋하는 데 걸린 시간",
    explicit_bucket_boundaries_advisory=BATCH_BUCKETS_S,
)
FRESHNESS = meter.create_histogram(
    "consumer_freshness",
    unit="s",
    description="새로 저장한 게시물의 DB 커밋 시각 - Jetstream 이벤트 시각",
    explicit_bucket_boundaries_advisory=FRESHNESS_BUCKETS_S,
)


def init_counters() -> None:
    """드문 일을 세는 카운터를 0으로 먼저 내보낸다.

    첫 값이 1로 나타나면 Prometheus의 increase()가 늘어난 양을 0으로 봐서 첫 사건을 놓친다.
    """
    for counter in (LOST_MESSAGES, BATCH_FAILURES):
        counter.add(0)
    EVENTS.add(0, {"outcome": "dlq"})


def record_batch(result: BatchResult, duration_s: float) -> None:
    """커밋이 끝난 배치만 센다. 롤백된 배치를 세면 다시 읽을 때 두 번 센다."""
    committed_at = time.time()
    for outcome, count in result.outcomes.items():
        EVENTS.add(count, {"outcome": outcome})
    if result.lost_messages:
        LOST_MESSAGES.add(result.lost_messages)
    for time_us in result.inserted_times_us:
        FRESHNESS.record(committed_at - time_us / 1_000_000)
    BATCH_DURATION.record(duration_s)


class Progress:
    """파티션별로 어디까지 커밋했는지. 내보낼 때마다 여기서 lag를 계산한다."""

    def __init__(self, kafka):
        self.kafka = kafka
        self.next_offsets: dict[int, int] = {}
        self.last_times_us: dict[int, int] = {}

    def assigned(self, saved: dict[int, int], partitions: list[int]) -> None:
        # DB에 offset이 없는 파티션은 0으로 둔다. lag 계산에서 남아 있는 첫 메시지로 바뀐다.
        self.next_offsets = {p: saved.get(p, 0) for p in partitions}
        self.last_times_us = {}

    def committed(self, result: BatchResult) -> None:
        for (_topic, partition), next_offset in result.next_offsets.items():
            self.next_offsets[partition] = next_offset
        self.last_times_us.update(result.last_times_us)

    def lag(self, _options: CallbackOptions) -> Iterable[Observation]:
        # 내보내기 스레드에서 불린다. 본 루프가 DB를 기다리며 멈춰 있어도 lag는 계속 나간다.
        for partition, next_offset in list(self.next_offsets.items()):
            try:
                low, high = self.kafka.get_watermark_offsets(
                    TopicPartition(EVENTS_TOPIC, partition), timeout=WATERMARK_TIMEOUT_S
                )
            except KafkaException as exc:
                log("consumer_lag_failed", partition=partition, error=str(exc))
                return  # 브로커가 답하지 않으면 나머지 파티션도 같다. 다음 번에 다시 묻는다.
            yield Observation(high - max(next_offset, low), {"partition": partition})

    def last_event_age(self, _options: CallbackOptions) -> Iterable[Observation]:
        # 적재가 멈추면 새 커밋이 없어도 이 값은 계속 커진다.
        now = time.time()
        for partition, time_us in list(self.last_times_us.items()):
            yield Observation(now - time_us / 1_000_000, {"partition": partition})

    def observe(self) -> None:
        meter.create_observable_gauge(
            "consumer_lag", [self.lag], description="Kafka에 남아 있고 아직 커밋하지 않은 메시지 수"
        )
        meter.create_observable_gauge(
            "consumer_last_event_age",
            [self.last_event_age],
            unit="s",
            description="마지막으로 커밋한 이벤트가 몇 초 전 것인지. lag를 시간으로 본 값",
        )
