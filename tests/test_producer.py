import base64
import json
import random

import pytest

from producer.backoff import Backoff
from producer.cursor import AckTracker
from producer.ingest import DeliveryFailed, Ingestor


class FakeKafka:
    """confluent_kafka.Producer의 produce/poll만 흉내 낸다. ack는 시험이 직접 일으킨다."""

    def __init__(self, buffer_full_times=0):
        self.sent = []  # (topic, key, value, on_delivery)
        self.buffer_full_times = buffer_full_times
        self.polls = 0

    def produce(self, topic, value, key, on_delivery):
        if self.buffer_full_times:
            self.buffer_full_times -= 1
            raise BufferError
        self.sent.append((topic, key, value, on_delivery))

    def poll(self, _timeout):
        self.polls += 1

    def ack(self, index, err=None):
        self.sent[index][3](err, None)


def commit(seq, rkey="3lxyz", operation="create"):
    payload = {
        "did": "did:plc:abc",
        "seq": seq,
        "time": "2026-12-20T00:00:00Z",
        "operation": operation,
        "collection": "app.bsky.feed.post",
        "rkey": rkey,
        "rev": "3lxyzabcde222",
        "cid": "bafy",
        "record": {"text": "hi"},
    }
    return json.dumps({"$type": "commit", **payload})


# --- 커서: ack 안 된 가장 작은 seq - 1 (ADR-007) ---


def test_cursor_waits_for_smallest_unacked():
    tracker = AckTracker(start_cursor=100)
    for seq in (101, 102, 103):
        tracker.sent(seq)
    tracker.acked(103)
    tracker.acked(102)
    assert tracker.safe_cursor() == 100  # 101이 아직이라 전진하지 않는다
    tracker.acked(101)
    assert tracker.safe_cursor() == 103


def test_cursor_starts_from_saved_value():
    assert AckTracker(start_cursor=55).safe_cursor() == 55
    assert AckTracker(start_cursor=None).safe_cursor() is None


# --- 백오프: 1→60초, ±20% (ADR-003) ---


def test_backoff_doubles_caps_and_resets():
    backoff = Backoff(random.Random(0))
    delays = [backoff.next_delay() for _ in range(10)]
    bases = [1, 2, 4, 8, 16, 32, 60, 60, 60, 60]
    for delay, base in zip(delays, bases, strict=True):
        assert base * 0.8 <= delay <= base * 1.2
    backoff.reset()
    assert 0.8 <= backoff.next_delay() <= 1.2


# --- 메시지 처리 ---


def test_valid_event_goes_to_events_topic_and_cursor_moves_after_ack():
    kafka = FakeKafka()
    ingestor = Ingestor(kafka, start_cursor=9)
    ingestor.handle(commit(10))
    topic, key, value, _ = kafka.sent[0]
    assert topic == "jetstream.events"
    assert key == "at://did:plc:abc/app.bsky.feed.post/3lxyz"
    assert json.loads(value)["source_seq"] == 10
    assert ingestor.tracker.safe_cursor() == 9  # ack 전에는 전진하지 않는다
    kafka.ack(0)
    assert ingestor.tracker.safe_cursor() == 10


def test_invalid_event_goes_to_dlq_with_original_reason_and_position():
    kafka = FakeKafka()
    ingestor = Ingestor(kafka, start_cursor=None)
    bad = commit(11, operation="move")
    ingestor.handle(bad)
    topic, key, value, _ = kafka.sent[0]
    record = json.loads(value)
    assert topic == "jetstream.dlq"
    assert key is None
    assert "operation" in record["reason"]
    assert record["source_seq"] == 11
    assert base64.b64decode(record["original_base64"]).decode() == bad
    kafka.ack(0)
    assert ingestor.tracker.safe_cursor() == 11  # DLQ에 들어간 것도 처리 완료다


def test_unparseable_message_goes_to_dlq():
    kafka = FakeKafka()
    Ingestor(kafka, start_cursor=None).handle("not json")
    assert kafka.sent[0][0] == "jetstream.dlq"


def test_unhandled_type_advances_cursor_without_sending():
    kafka = FakeKafka()
    ingestor = Ingestor(kafka, start_cursor=1)
    ingestor.handle(json.dumps({"$type": "sync", "did": "did:plc:abc", "seq": 2}))
    assert kafka.sent == []
    assert ingestor.tracker.safe_cursor() == 2


def test_outdated_cursor_records_gap_up_to_next_seq():
    kafka = FakeKafka()
    ingestor = Ingestor(kafka, start_cursor=500)
    ingestor.handle(json.dumps({"$type": "info", "name": "OutdatedCursor", "message": "too old"}))
    ingestor.handle(commit(9000))
    assert ingestor.gaps == [(500, 9000)]


def test_buffer_full_waits_then_sends():
    kafka = FakeKafka(buffer_full_times=2)
    Ingestor(kafka, start_cursor=None).handle(commit(1))
    assert kafka.polls == 2
    assert len(kafka.sent) == 1


def test_delivery_failure_stops_the_process_and_cursor_stays():
    kafka = FakeKafka()
    ingestor = Ingestor(kafka, start_cursor=0)
    ingestor.handle(commit(1))
    with pytest.raises(DeliveryFailed):
        kafka.ack(0, err="timed out")
    assert ingestor.tracker.safe_cursor() == 0
