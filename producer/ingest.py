"""Jetstream 메시지 한 건을 처리한다: 봉투로 바꾸고, 검증하고, Kafka(정상 또는 DLQ)로 보낸다.

연결·재연결은 main.py가 맡고, 여기서는 메시지 한 건과 커서 계산만 다룬다.
그래서 가짜 Kafka로 시험할 수 있다.
"""

import base64
import json
from datetime import UTC, datetime

from common.jsonlog import log
from producer import metrics
from producer.config import BUFFER_FULL_WAIT_S, DLQ_TOPIC, EVENTS_TOPIC
from producer.cursor import AckTracker
from producer.envelope import build_envelope, event_type, unwrap, validate_event

# 저장할 이벤트 종류. sync 같은 나머지는 받기만 하고 커서만 전진시킨다 (ADR-004).
HANDLED_TYPES = {"commit", "account", "identity"}


class Ingestor:
    def __init__(self, kafka, start_cursor: int | None):
        # kafka는 confluent_kafka.Producer 또는 같은 메서드(produce, poll)를 가진 시험용 가짜.
        self.kafka = kafka
        self.tracker = AckTracker(start_cursor)
        # 서버가 "커서가 너무 오래됐다"고 알리면, 다음에 오는 이벤트의 seq가 새 하한이다.
        # 그 값을 알기 전까지 (우리가 가진 마지막 커서)를 여기에 들고 있는다.
        self.gap_from: int | None = None
        self.gaps: list[tuple[int, int]] = []  # 아직 DB에 기록하지 않은 (last_cursor, new_floor)
        self.last_event_time_us: int | None = None  # 지표용. 마지막으로 받은 이벤트의 시각

    def handle(self, message: str | bytes) -> None:
        received_at = datetime.now(UTC)
        try:
            raw = json.loads(message)
        except (ValueError, UnicodeDecodeError) as exc:
            self._send_dlq(message, f"invalid_json: {exc}", None, received_at)
            return
        kind = event_type(raw)
        if kind == "info":
            self._handle_info(unwrap(raw))
            return
        seq = unwrap(raw).get("seq")
        self._note_gap_floor(seq)
        if kind not in HANDLED_TYPES:
            self._skip(seq)
            return
        envelope = build_envelope(raw, received_at)
        errors = validate_event(envelope)
        if errors:
            self._send_dlq(message, "invalid: " + ",".join(errors), seq, received_at)
            return
        self.last_event_time_us = envelope["source_time_us"]
        metrics.EVENTS.add(1, {"outcome": "event"})
        key = envelope["uri"] if envelope["kind"] == "commit" else envelope["did"]
        self._produce(EVENTS_TOPIC, key, json.dumps(envelope).encode(), seq)

    def _handle_info(self, info: dict) -> None:
        """서버의 안내 메시지. OutdatedCursor면 되감기 한도를 넘어 일부를 건너뛰었다는 뜻이다.

        시각 커서에만 온다. main.py가 CursorTooOld로 거절당한 뒤 시각 커서로 다시 붙는다 (ADR-003).
        """
        log("jetstream_info", name=info.get("name"), message=info.get("message"))
        if info.get("name") == "OutdatedCursor":
            self.gap_from = self.tracker.safe_cursor()

    def _note_gap_floor(self, seq) -> None:
        """OutdatedCursor 뒤 첫 이벤트의 seq를 새 하한으로 기록 대기열에 넣는다.

        유실을 숨기지 않는다 (CLAUDE.md §4-5).
        """
        if self.gap_from is not None and isinstance(seq, int):
            self.gaps.append((self.gap_from, seq))
            log("jetstream_gap", last_cursor=self.gap_from, new_floor=seq)
            metrics.GAPS.add(1)
            self.gap_from = None

    def _skip(self, seq) -> None:
        """저장하지 않는 이벤트. 보낼 것이 없으니 바로 끝난 것으로 친다."""
        metrics.EVENTS.add(1, {"outcome": "skipped"})
        if isinstance(seq, int):
            self.tracker.sent(seq)
            self.tracker.acked(seq)

    def _send_dlq(self, message, reason: str, seq, received_at: datetime) -> None:
        """검증 실패 원본을 버리지 않고 DLQ로 보낸다: 원본 + 사유 + 원본 위치 (CLAUDE.md §4-4)."""
        original = message if isinstance(message, bytes) else message.encode()
        dlq_record = {
            "stage": "producer",
            "reason": reason,
            "source_seq": seq,
            "received_at": received_at.isoformat(),
            "original_base64": base64.b64encode(original).decode(),
        }
        log("producer_dlq", reason=reason, source_seq=seq)
        metrics.EVENTS.add(1, {"outcome": "dlq"})
        self._produce(DLQ_TOPIC, None, json.dumps(dlq_record).encode(), seq)

    def _produce(self, topic: str, key: str | None, value: bytes, seq) -> None:
        """Kafka로 보내고, ack가 오면 커서 계산에서 그 seq를 지운다.

        seq를 sent()로 먼저 등록한 뒤 보낸다. 순서가 반대면 ack가 먼저 와서 지운 뒤에 등록되어
        영원히 pending으로 남을 수 있다. 콜백은 poll() 안에서만 불려 실제로는 드물지만,
        순서로 확실히 막는다.
        """
        if isinstance(seq, int):
            self.tracker.sent(seq)
        while True:
            try:
                self.kafka.produce(
                    topic, value=value, key=key, on_delivery=self._delivery(topic, seq)
                )
                return
            except BufferError:
                # 보낼 버퍼가 찼다. Kafka 응답을 기다리는 동안 Jetstream 수신도 멈춘다
                # (ADR-007 producer 5).
                self.kafka.poll(BUFFER_FULL_WAIT_S)

    def _delivery(self, topic: str, seq):
        def on_delivery(err, _msg):
            if err is not None:
                # idempotent producer가 재시도를 다 하고도 실패했다. 이 seq는 ack되지 않으므로
                # 커서가 여기서 멈춘다. 프로세스를 끝내 K8s가 재시작하면 커서부터 다시 받는다.
                raise DeliveryFailed(f"seq={seq}: {err}")
            metrics.KAFKA_ACKS.add(1, {"topic": topic})
            if isinstance(seq, int):
                self.tracker.acked(seq)

        return on_delivery


class DeliveryFailed(Exception):
    """Kafka가 메시지를 끝내 받지 못했다. 잡지 말고 프로세스를 끝낸다."""
