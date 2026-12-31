"""consumer 진입점: Kafka에서 배치를 읽어 DB 트랜잭션 하나로 적재한다 (ADR-007).

python -m consumer.main
"""

import json
import signal
import time
from pathlib import Path

import psycopg
from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaException, Producer, TopicPartition

from common.jsonlog import log
from common.metrics import start_metrics, stop_metrics
from consumer import metrics
from consumer.batch import Record, process_batch
from consumer.config import (
    BATCH_MAX_MESSAGES,
    BATCH_MAX_WAIT_S,
    DATABASE_URL,
    DB_CONNECT_TIMEOUT_S,
    DB_RETRY_WAIT_S,
    DLQ_FLUSH_TIMEOUT_S,
    DLQ_TOPIC,
    EVENTS_TOPIC,
    KAFKA_CONSUMER_CONFIG,
    KAFKA_DLQ_PRODUCER_CONFIG,
)

LOAD_OFFSETS = (Path(__file__).parent / "sql" / "load_offsets.sql").read_text()


def db_offsets(conn: psycopg.Connection) -> dict[int, int]:
    """DB에 저장된 파티션별 다음 offset. 진짜 위치는 Kafka가 아니라 여기다."""
    rows = conn.execute(LOAD_OFFSETS, {"topic": EVENTS_TOPIC}).fetchall()
    return dict(rows)


def connect_db() -> psycopg.Connection:
    return psycopg.connect(DATABASE_URL, autocommit=True, connect_timeout=DB_CONNECT_TIMEOUT_S)


class ConsumerApp:
    def __init__(self):
        self.conn = connect_db()
        self.kafka = Consumer(KAFKA_CONSUMER_CONFIG)
        self.dlq = Producer(KAFKA_DLQ_PRODUCER_CONFIG)
        self.progress = metrics.Progress(self.kafka)
        self.stopping = False

    def on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        """파티션을 받으면 DB의 offset으로 시작 위치를 정한다.

        DB에 없으면(처음 시작) 처음부터 읽는다 (ADR-007 consumer 3).
        """
        saved = db_offsets(self.conn)
        for tp in partitions:
            tp.offset = saved.get(tp.partition, OFFSET_BEGINNING)
        log("consumer_assigned", offsets={tp.partition: tp.offset for tp in partitions})
        consumer.assign(partitions)
        self.progress.assigned(saved, [tp.partition for tp in partitions])

    def seek_to_db_offsets(self) -> None:
        """DB 트랜잭션이 실패한 뒤, 읽어 둔 메시지를 버리고 DB가 기억하는 위치로 되돌아간다."""
        saved = db_offsets(self.conn)
        for tp in self.kafka.assignment():
            offset = saved.get(tp.partition, OFFSET_BEGINNING)
            self.kafka.seek(TopicPartition(tp.topic, tp.partition, offset))

    def send_dlq(self, dead_letters: list[dict]) -> None:
        """DLQ로 보내고 ack까지 기다린다. 다 들어가지 않으면 예외로 배치 커밋을 막는다."""
        for item in dead_letters:
            log(
                "consumer_dlq",
                reason=item["reason"],
                partition=item["partition"],
                offset=item["offset"],
            )
            self.dlq.produce(DLQ_TOPIC, value=json.dumps(item).encode())
        if self.dlq.flush(DLQ_FLUSH_TIMEOUT_S) > 0:
            raise RuntimeError("DLQ flush timed out")

    def run(self) -> None:
        self.kafka.subscribe([EVENTS_TOPIC], on_assign=self.on_assign)
        while not self.stopping:
            messages = self.kafka.consume(BATCH_MAX_MESSAGES, timeout=BATCH_MAX_WAIT_S)
            records = [self.to_record(m) for m in messages if m.error() is None]
            for m in messages:
                if m.error() is not None:
                    log("consumer_kafka_error", error=str(m.error()))
            if records:
                self.commit_batch(records)

    def commit_batch(self, records: list[Record]) -> None:
        started = time.monotonic()
        try:
            result = process_batch(self.conn, records, self.send_dlq)
        except (psycopg.OperationalError, RuntimeError) as exc:
            # failover 중이거나 DLQ가 응답하지 않는다. 트랜잭션은 롤백됐다.
            log("consumer_batch_failed", error=str(exc), size=len(records))
            metrics.BATCH_FAILURES.add(1)
            self.recover()
            return
        metrics.record_batch(result, time.monotonic() - started)
        self.progress.committed(result)
        log("consumer_batch_committed", size=len(records))
        # Kafka 쪽 offset 커밋은 DB 커밋 뒤, 비동기로, lag 모니터링 용도로만 한다 (ADR-007).
        try:
            self.kafka.commit(asynchronous=True)
        except KafkaException as exc:
            log("consumer_kafka_commit_failed", error=str(exc))

    def recover(self) -> None:
        """DB에 다시 붙고, DB의 offset으로 되돌아가 같은 배치를 다시 읽게 한다.

        failover 중에는 붙자마자 또 끊길 수 있다. offset을 읽는 것까지 끝나야 복구된 것으로 본다.
        """
        while not self.stopping:
            time.sleep(DB_RETRY_WAIT_S)
            try:
                self.conn = connect_db()
                self.seek_to_db_offsets()
                return
            except psycopg.OperationalError as exc:
                log("consumer_db_reconnect_failed", error=str(exc))

    @staticmethod
    def to_record(message) -> Record:
        return Record(message.topic(), message.partition(), message.offset(), message.value())


def main() -> None:
    provider = start_metrics("consumer")
    metrics.init_counters()
    app = ConsumerApp()
    app.progress.observe()

    def stop(_signum, _frame):
        # 지금 배치는 끝까지 처리하고 멈춘다. 중간에 끊어도 트랜잭션이라 안전하지만 깔끔하게 끝낸다.
        app.stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    log("consumer_start")
    app.run()
    # lag를 재는 스레드가 Kafka 연결을 쓴다. 지표를 먼저 멈춘 뒤 연결을 닫는다.
    stop_metrics(provider)
    app.kafka.close()
    log("consumer_stop")


if __name__ == "__main__":
    main()
