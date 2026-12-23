-- Kafka에서 읽기 전에 지워진 구간. last_cursor 다음부터 new_floor 앞까지의 offset이 유실이다 (CLAUDE.md §4-5).
-- 한 배치에서 파티션 여러 개가 걸릴 수 있어 now()(트랜잭션 동안 같은 값) 대신 clock_timestamp()를 쓴다.
INSERT INTO ingest_gaps (detected_at, source, last_cursor, new_floor)
VALUES (clock_timestamp(), %(source)s, %(last_cursor)s, %(new_floor)s)
