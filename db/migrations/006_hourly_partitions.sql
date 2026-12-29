-- 파티션 단위를 하루에서 1시간으로 바꾼다 (ADR-009 정정 2026-12-29).
-- 하루치를 한꺼번에 지우면 삭제 직전에 거의 4일치가 쌓인다. 1시간 단위면 3일 + 1시간까지만 쌓인다.
-- 이미 있는 하루 파티션은 그대로 두고, 기한이 되면 전처럼 통째로 지운다.

-- 1. rev_time이 1970년인 행(005 참고)을 DEFAULT에서 전용 파티션으로 옮긴다.
-- 새 파티션을 붙일 때마다 PostgreSQL은 그 범위의 행이 DEFAULT에 없는지 DEFAULT 전체를 읽어 확인하고,
-- 그동안 INSERT가 멈춘다. 1시간마다 붙이려면 DEFAULT가 거의 비어 있어야 한다.
-- 행을 복사하지 않고, 지금의 DEFAULT 테이블을 떼어 이름과 범위만 바꿔 다시 붙인다.
LOCK TABLE post_events IN ACCESS EXCLUSIVE MODE;
ALTER TABLE post_events DETACH PARTITION post_events_default;
ALTER TABLE post_events_default RENAME TO post_events_early;
ALTER INDEX post_events_default_pkey RENAME TO post_events_early_pkey;
ALTER INDEX post_events_default_inserted_at_idx RENAME TO post_events_early_inserted_at_idx;

CREATE TABLE post_events_default PARTITION OF post_events DEFAULT;
CREATE INDEX post_events_default_inserted_at_idx ON post_events_default (inserted_at);

-- 2020년보다 뒤인 행(시계가 앞서간 PDS 등)은 전용 파티션의 범위 밖이라 새 DEFAULT로 보낸다.
WITH moved AS (
    DELETE FROM post_events_early WHERE rev_time >= '2020-01-01 00:00+00' RETURNING *
) INSERT INTO post_events_default SELECT * FROM moved;

-- 2020년은 Bluesky가 생기기 전이라, 시계로 만든 rev는 이 범위에 들어오지 않는다.
ALTER TABLE post_events ATTACH PARTITION post_events_early
    FOR VALUES FROM (MINVALUE) TO ('2020-01-01 00:00+00');

-- 2. 파티션을 1시간 단위로 만든다. 인자의 뜻이 일에서 시간으로 바뀌므로 지우고 다시 만든다.
DROP FUNCTION ensure_partitions(integer);
CREATE FUNCTION ensure_partitions(hours_ahead integer DEFAULT 24)
RETURNS SETOF text
LANGUAGE plpgsql
-- 이름과 경계를 모두 UTC로 만든다. 부르는 쪽의 세션 시간대가 달라도 결과가 같다.
SET timezone = 'UTC'
AS $$
DECLARE
    lower_ts  timestamptz;
    upper_ts  timestamptz;
    part_name text;
BEGIN
    FOR i IN 0..hours_ahead LOOP
        lower_ts := date_trunc('hour', now()) + i * interval '1 hour';
        upper_ts := lower_ts + interval '1 hour';
        part_name := 'post_events_' || to_char(lower_ts, 'YYYYMMDDHH24');
        CONTINUE WHEN to_regclass(part_name) IS NOT NULL;
        -- 전에 만든 하루 파티션이 이 시간을 덮고 있으면 만들지 않는다. 범위가 겹치면 붙일 수 없다.
        CONTINUE WHEN to_regclass('post_events_' || to_char(lower_ts, 'YYYYMMDD')) IS NOT NULL;
        -- 옮기는 동안 consumer가 DEFAULT에 같은 시간의 행을 또 넣지 못하게 막는다. 읽기는 된다.
        LOCK TABLE post_events_default IN SHARE ROW EXCLUSIVE MODE;
        EXECUTE format('CREATE TABLE %I (LIKE post_events INCLUDING ALL)', part_name);
        EXECUTE format(
            'WITH moved AS (
                 DELETE FROM post_events_default WHERE rev_time >= $1 AND rev_time < $2 RETURNING *
             ) INSERT INTO %I SELECT * FROM moved', part_name) USING lower_ts, upper_ts;
        EXECUTE format('ALTER TABLE post_events ATTACH PARTITION %I FOR VALUES FROM (%L) TO (%L)',
                       part_name, lower_ts, upper_ts);
        RETURN NEXT part_name;
    END LOOP;
END;
$$;

-- 3. 보존: 끝나는 시각이 retain_days일보다 오래된 파티션을 지운다. 005와 달리 자정이 아니라 시간 단위로 센다.
CREATE OR REPLACE FUNCTION maintain_partitions(retain_days integer DEFAULT 3)
RETURNS TABLE (action text, partition_name text)
LANGUAGE plpgsql
SET timezone = 'UTC'
-- DROP은 consumer 트랜잭션이 끝나길 기다리고, 그동안 뒤에 온 INSERT도 줄을 선다.
-- 5초 안에 잠금을 못 얻으면 포기한다. 다음 시간에 다시 시도한다.
SET lock_timeout = '5s'
AS $$
DECLARE
    keep_from timestamptz := date_trunc('hour', now()) - retain_days * interval '1 day';
    deleted   bigint;
BEGIN
    -- 0이나 음수면 지금 쓰는 파티션까지 지울 수 있다. 실수로 넣은 값은 거부한다.
    IF retain_days < 1 THEN
        RAISE EXCEPTION 'retain_days는 1 이상이어야 한다: %', retain_days;
    END IF;

    -- 이 두 파티션의 rev_time은 믿을 수 없으므로 우리가 저장한 시각(inserted_at)으로 센다.
    -- 최근 행까지 섞여 있어 DROP을 못 쓰고 DELETE한다. 빈 자리는 VACUUM 뒤 새 행이 다시 쓴다.
    -- 지운 행이 다시 오면 롤업이 두 번 센다. 재전송은 Jetstream 되감기 한도(36시간) 안에서만 오므로 3일이면 안전하다.
    action := 'delete';
    FOREACH partition_name IN ARRAY ARRAY['post_events_early', 'post_events_default'] LOOP
        EXECUTE format('DELETE FROM %I WHERE inserted_at < $1', partition_name) USING keep_from;
        GET DIAGNOSTICS deleted = ROW_COUNT;
        IF deleted > 0 THEN
            RAISE NOTICE '%: % rows deleted', partition_name, deleted;
            RETURN NEXT;
        END IF;
    END LOOP;

    -- 부모 테이블부터 잠근다. consumer의 INSERT와 같은 순서(부모 → 파티션)라야 데드락이 나지 않는다 (005 참고).
    -- 이 잠금은 함수가 끝날 때까지 INSERT를 막는다. 그래서 오래 걸릴 수 있는 DELETE는 위에서 먼저 한다.
    LOCK TABLE post_events IN ACCESS EXCLUSIVE MODE;

    action := 'create';
    FOR partition_name IN SELECT ensure_partitions() LOOP
        RETURN NEXT;
    END LOOP;

    action := 'drop';
    FOR partition_name IN
        SELECT c.relname
        FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
        WHERE i.inhparent = 'post_events'::regclass
          -- 이름에서 파티션이 끝나는 시각을 구한다. 이름에 날짜가 없는 파티션은 NULL이라 지우지 않는다.
          AND CASE
                  WHEN c.relname ~ '^post_events_[0-9]{8}$'
                      THEN to_timestamp(right(c.relname, 8), 'YYYYMMDD') + interval '1 day'
                  WHEN c.relname ~ '^post_events_[0-9]{10}$'
                      THEN to_timestamp(right(c.relname, 10), 'YYYYMMDDHH24') + interval '1 hour'
              END <= keep_from
        ORDER BY c.relname
    LOOP
        EXECUTE format('DROP TABLE %I', partition_name);
        RETURN NEXT;
    END LOOP;
END;
$$;

SELECT ensure_partitions();
