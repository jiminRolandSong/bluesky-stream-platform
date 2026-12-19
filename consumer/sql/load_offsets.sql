-- 시작하거나 파티션을 새로 받으면 여기서 읽은 위치로 seek한다 (ADR-007 consumer 3).
SELECT partition, next_offset FROM consumer_offsets WHERE topic = %(topic)s
