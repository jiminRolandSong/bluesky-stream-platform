"""일부러 틀리게 만든 consumer. 위치를 DB가 아니라 Kafka의 offset에서 읽는다. 배포하지 않는다.

흔히 쓰는 방식이고 평소에는 문제가 없다. 하지만 비동기 복제에서 primary를 잃으면 마지막 커밋이
사라지는데, Kafka의 offset은 이미 넘어가 있어 그 이벤트를 다시 읽지 않는다 (ADR-007의 탈락 선택지).
chaos/inject.sh replica-lag-bug가 이 파일로 유실을 재현한다. 나머지 동작은 진짜 consumer와 같다.
"""

from confluent_kafka import Consumer, TopicPartition

from consumer import main
from consumer.main import ConsumerApp, db_offsets


class KafkaOffsetConsumer(ConsumerApp):
    def on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        # 위치를 정하지 않고 받으면 클라이언트가 Kafka에 커밋된 offset부터 읽는다.
        consumer.assign(partitions)
        self.progress.assigned(db_offsets(self.conn), [tp.partition for tp in partitions])

    def seek_to_db_offsets(self) -> None:
        for committed in self.kafka.committed(self.kafka.assignment()):
            self.kafka.seek(committed)


if __name__ == "__main__":
    main.ConsumerApp = KafkaOffsetConsumer
    main.main()
