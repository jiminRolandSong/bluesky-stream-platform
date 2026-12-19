-- 되감기 한도를 넘어 건너뛴 구간을 남긴다. last_cursor 다음부터 new_floor 앞까지가 유실이다 (ADR-003).
INSERT INTO ingest_gaps (detected_at, source, last_cursor, new_floor)
VALUES (now(), %(source)s, %(last_cursor)s, %(new_floor)s)
