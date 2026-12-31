"""틀린 consumer가 정말 Kafka의 offset으로 되돌아가는지 본다 (chaos/kafka_offset_consumer.py)."""

from confluent_kafka import TopicPartition

from chaos.kafka_offset_consumer import KafkaOffsetConsumer
from consumer.main import ConsumerApp


class FakeKafka:
    def __init__(self):
        self.seeks = []

    def assignment(self):
        return [TopicPartition("jetstream.events", 0)]

    def committed(self, partitions):
        return [TopicPartition(tp.topic, tp.partition, 20) for tp in partitions]

    def seek(self, tp):
        self.seeks.append(tp.offset)


def test_db_is_behind_kafka(db):
    """failover로 DB의 offset이 10으로 돌아가고 Kafka에는 20이 남은 상황."""
    db.execute("INSERT INTO consumer_offsets VALUES ('jetstream.events', 0, 10)")
    seeks = {}
    for cls in (ConsumerApp, KafkaOffsetConsumer):
        app = object.__new__(cls)
        app.conn, app.kafka = db, FakeKafka()
        app.seek_to_db_offsets()
        seeks[cls] = app.kafka.seeks
    assert seeks == {ConsumerApp: [10], KafkaOffsetConsumer: [20]}
