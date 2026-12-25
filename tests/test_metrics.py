"""지표 시험. 실제 SDK로 기록하고 메모리에서 읽는다."""

import json
from datetime import UTC, datetime, timedelta

import pytest
from confluent_kafka import KafkaError, KafkaException
from opentelemetry import metrics as otel
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

from common.metrics import start_metrics, stop_metrics
from consumer import metrics as consumer_metrics
from consumer.batch import BatchResult, process_batch
from producer.ingest import Ingestor
from producer.metrics import observe_ingestor
from tests.test_consumer_batch import DlqSink, post, records
from tests.test_producer import FakeKafka, commit


@pytest.fixture(scope="session")
def reader():
    # OpenTelemetry는 프로세스에 provider를 한 번만 등록하게 한다. 그래서 세션에 하나만 둔다.
    reader = InMemoryMetricReader()
    otel.set_meter_provider(MeterProvider(metric_readers=[reader]))
    return reader


def points(reader, name: str) -> dict:
    """지표 하나의 현재 값들. {속성 값들: 데이터 포인트}"""
    data = reader.get_metrics_data()
    found = {}
    for resource in data.resource_metrics if data else []:
        for scope in resource.scope_metrics:
            for metric in scope.metrics:
                if metric.name == name:
                    for point in metric.data.data_points:
                        found[tuple(point.attributes.values())] = point
    return found


def value(reader, name: str, *labels) -> float:
    point = points(reader, name).get(labels)
    return point.value if point else 0


def test_metrics_are_off_without_endpoint(monkeypatch):
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_ENDPOINT", raising=False)
    provider = start_metrics("test")
    assert provider is None
    stop_metrics(provider)


def test_producer_counts_outcomes_and_acks(reader):
    names = [("jetstream_events", o) for o in ("event", "dlq", "skipped")]
    names.append(("jetstream_kafka_acks", "jetstream.events"))
    before = [value(reader, *n) for n in names]
    kafka = FakeKafka()
    ingestor = Ingestor(kafka, start_cursor=None)
    ingestor.handle(commit(1))
    ingestor.handle(commit(2, operation="move"))
    ingestor.handle(json.dumps({"$type": "sync", "did": "did:plc:abc", "seq": 3}))
    kafka.ack(0)  # 이벤트만 ack됐다. DLQ 메시지는 아직이다.
    after = [value(reader, *n) for n in names]
    assert [a - b for a, b in zip(after, before, strict=True)] == [1, 1, 1, 1]

    observe_ingestor(ingestor)
    assert value(reader, "jetstream_kafka_pending") == 1
    sent_at = datetime(2026, 12, 20, tzinfo=UTC)  # commit()의 이벤트 시각
    expected = (datetime.now(UTC) - sent_at).total_seconds()
    assert value(reader, "jetstream_last_event_age") == pytest.approx(expected, abs=5)


def test_batch_result_separates_new_duplicate_and_dlq(db):
    first = process_batch(db, records(post("a", source_time_us=5)), DlqSink())
    assert first.outcomes == {"inserted": 1}
    assert first.inserted_times_us == [5]
    batch = records(
        post("a", source_time_us=5),
        post("b", source_time_us=7),
        post("bad", operation="move"),
        start=4,
    )
    second = process_batch(db, batch, DlqSink())
    assert second.outcomes == {"duplicate": 1, "inserted": 1, "dlq": 1}
    assert second.inserted_times_us == [7]  # 중복은 이미 한 번 쟀다
    assert second.last_times_us == {0: 7}
    assert second.lost_messages == 3  # DB는 1을 기대했는데 4부터 왔다


def test_freshness_bucket_edge_is_the_slo_threshold(reader):
    now_us = int(datetime.now(UTC).timestamp() * 1_000_000)
    old_us = now_us - timedelta(seconds=45) // timedelta(microseconds=1)
    before = points(reader, "consumer_freshness").get(())
    consumer_metrics.record_batch(BatchResult(inserted_times_us=[now_us, old_us]), 0.1)
    after = points(reader, "consumer_freshness")[()]
    edge = after.explicit_bounds.index(30)
    within = sum(after.bucket_counts[: edge + 1])
    within -= sum(before.bucket_counts[: edge + 1]) if before else 0
    assert within == 1  # 45초 걸린 것은 30초 안에 들지 않는다


class FakeWatermarks:
    def __init__(self, low, high):
        self.low, self.high = low, high

    def get_watermark_offsets(self, _tp, timeout):
        if self.high is None:
            raise KafkaException(KafkaError(KafkaError._TIMED_OUT))
        return self.low, self.high


def test_lag_uses_committed_offset_and_ignores_deleted_messages():
    progress = consumer_metrics.Progress(FakeWatermarks(low=100, high=150))
    progress.assigned({0: 120, 1: 90}, [0, 1, 2])  # 1은 지워진 곳, 2는 DB에 기록 없음
    assert [o.value for o in progress.lag(None)] == [30, 50, 50]
    progress.committed(BatchResult(next_offsets={("jetstream.events", 0): 150}))
    assert [o.value for o in progress.lag(None)] == [0, 50, 50]


def test_lag_is_skipped_when_broker_does_not_answer():
    progress = consumer_metrics.Progress(FakeWatermarks(low=0, high=None))
    progress.assigned({}, [0])
    assert list(progress.lag(None)) == []
