-- 파티션별 다음 offset. 데이터와 같은 트랜잭션에서 저장한다 (ADR-007).
INSERT INTO consumer_offsets (topic, partition, next_offset)
VALUES (%(topic)s, %(partition)s, %(next_offset)s)
ON CONFLICT (topic, partition) DO UPDATE
SET next_offset = EXCLUDED.next_offset,
    updated_at = now()
