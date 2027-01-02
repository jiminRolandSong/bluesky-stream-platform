import asyncio
import base64
import json
import random
import re
from pathlib import Path

import pytest
import websockets

from common.limits import KAFKA_MAX_MESSAGE_BYTES, WS_MAX_MESSAGE_BYTES
from consumer.batch import Record, dead_letter
from producer.backoff import Backoff
from producer.config import RECEIVE_BURST
from producer.cursor import AckTracker
from producer.ingest import DeliveryFailed, Ingestor
from producer.main import connection_was_useful, cursor_too_old
from producer.ratelimit import RateLimiter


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


def test_backoff_resets_when_short_connection_made_progress():
    assert connection_was_useful(lasted_s=14, cursor_before=100, cursor_after=200)
    assert connection_was_useful(lasted_s=60, cursor_before=100, cursor_after=100)
    # 받은 것 없이 바로 끊기면 서버에 부담을 주지 않게 대기를 계속 늘린다
    assert not connection_was_useful(lasted_s=1, cursor_before=100, cursor_after=100)


# --- 수신 속도 상한 (ADR-007 producer 6) ---


def run_limiter(events, gap_s, burst):
    """gap_s 간격의 이벤트를 통과시키고 (걸린 시간, 기다린 횟수)를 돌려준다. 시계는 가짜다."""
    now = 0.0
    sleeps = []

    async def sleep(seconds):
        nonlocal now
        now += seconds
        sleeps.append(seconds)

    async def go():
        nonlocal now
        limiter = RateLimiter(500, burst, clock=lambda: now, sleep=sleep)
        for _ in range(events):
            await limiter.wait()
            now += gap_s

    asyncio.run(go())
    return now, len(sleeps)


def test_long_backlog_is_limited_after_burst():
    seconds, _ = run_limiter(events=11_000, gap_s=0.0001, burst=1000)
    assert 19 <= seconds <= 21  # 처음 1,000건은 바로, 나머지 10,000건은 초당 500건


def test_short_burst_passes_without_waiting():
    _, sleeps = run_limiter(events=40_000, gap_s=1 / 1000, burst=RECEIVE_BURST)
    assert sleeps == 0


def test_live_traffic_is_not_delayed():
    _, sleeps = run_limiter(events=1000, gap_s=1 / 80, burst=10)
    assert sleeps == 0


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


# --- 큰 메시지: 받을 수 있는 가장 큰 이벤트도 Kafka 한도 안에 들어간다 (common/limits.py) ---


def test_largest_event_fits_kafka_limit_even_in_consumer_dlq():
    # 봉투에서 가장 많이(3배) 늘어나는 2바이트 글자로 수신 한도를 채운다.
    text = "é" * ((WS_MAX_MESSAGE_BYTES - 1000) // 2)
    event = json.loads(commit(12))
    event["record"] = {"text": text}
    message = json.dumps(event, ensure_ascii=False)
    assert WS_MAX_MESSAGE_BYTES - 1000 < len(message.encode()) <= WS_MAX_MESSAGE_BYTES
    kafka = FakeKafka()
    Ingestor(kafka, start_cursor=None).handle(message)
    value = kafka.sent[0][2]
    dlq_message = dead_letter(Record("jetstream.events", 0, 1, value), ValueError("db"))
    assert len(value) < KAFKA_MAX_MESSAGE_BYTES
    assert len(json.dumps(dlq_message).encode()) < KAFKA_MAX_MESSAGE_BYTES


def test_topic_limit_matches_client_limit():
    script = Path(__file__).parents[1] / "deploy/k8s/kafka/create-topics.sh"
    topic_limit = re.search(r"^MAX_MESSAGE_BYTES=(\d+)$", script.read_text(), re.M)
    assert int(topic_limit[1]) == KAFKA_MAX_MESSAGE_BYTES


@pytest.mark.parametrize(
    ("status", "body", "expected"),
    [
        (400, b'{"error":"CursorTooOld","message":"cursor 1 below lookback floor 2"}', True),
        (400, b'{"error":"InvalidRequest"}', False),  # 다른 잘못이면 커서를 버리지 않는다
        (502, b"CursorTooOld", False),
    ],
)
def test_only_cursor_too_old_gives_up_the_saved_cursor(status, body, expected):
    """실제 서버가 연결을 거절하게 해서 websockets가 주는 예외를 그대로 본다."""

    async def connect() -> Exception:
        def reject(connection, _request):
            return connection.respond(status, body.decode())

        async with websockets.serve(None, "127.0.0.1", 0, process_request=reject) as server:
            port = server.sockets[0].getsockname()[1]
            with pytest.raises(websockets.exceptions.InvalidStatus) as caught:
                # 재시도하지 않게 한 번만 붙는다. 5xx도 예외로 올라와야 한다.
                await websockets.connect(f"ws://127.0.0.1:{port}/")
            return caught.value

    assert cursor_too_old(asyncio.run(connect())) is expected


def test_other_errors_keep_the_saved_cursor():
    assert not cursor_too_old(OSError("connection refused"))
