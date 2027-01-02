-- Kafka의 데이터를 통째로 잃은 뒤, 아직 저장하지 못한 이벤트를 Jetstream에서 다시 받게 한다.
-- producer와 consumer를 모두 멈춘 상태에서 primary에 실행한다.
--   psql -v ON_ERROR_STOP=1 -d bluesky < db/recover-kafka-lost.sql
--
-- producer의 커서는 "Kafka까지 보낸 위치"다. Kafka가 사라지면 DB에 저장된 곳과의 차이가 유실이 된다.
-- 그래서 커서를 DB에 저장된 위치보다 앞으로 되돌린다. 겹쳐 받은 이벤트는 기본 키가 걸러 낸다.
BEGIN;

-- 파티션마다 저장된 위치가 다르다. 가장 먼저 멈춘 파티션의 마지막 저장 시각을 기준으로 잡고,
-- 그 앞 10분 동안 저장한 이벤트 중 가장 작은 seq로 간다. 10분은 여유분이다.
-- 그 사이 저장한 이벤트가 없으면 seq가 NULL이라 NOT NULL 제약에 걸려 전체가 취소된다. 조용히 넘어가지 않는다.
UPDATE ingest_cursor
SET cursor_seq = CASE WHEN stored.seq IS NOT NULL THEN least(cursor_seq, stored.seq) END,
    updated_at = now()
FROM (
    SELECT min(source_seq) AS seq
    FROM post_events, (SELECT min(updated_at) AS at FROM consumer_offsets) AS stopped
    WHERE inserted_at BETWEEN stopped.at - interval '10 minutes' AND stopped.at
) AS stored
RETURNING cursor_seq;

-- 새 Kafka의 offset은 0부터다. 옛 값이 남으면 새 메시지를 건너뛸 수 있다.
DELETE FROM consumer_offsets;

COMMIT;
