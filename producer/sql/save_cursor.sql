-- 안전한 커서(ack 안 된 가장 작은 seq - 1)를 저장한다 (ADR-007).
INSERT INTO ingest_cursor (source, cursor_seq)
VALUES (%(source)s, %(cursor_seq)s)
ON CONFLICT (source) DO UPDATE
SET cursor_seq = EXCLUDED.cursor_seq,
    updated_at = now()
