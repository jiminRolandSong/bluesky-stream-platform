-- 파티션 자동 관리: 앞으로 쓸 파티션을 만들고, 보존 기간이 지난 파티션을 지운다 (ADR-009).
-- CronJob(deploy/k8s/app/partition-maintenance.yaml)이 1시간마다 maintain_partitions()를 부른다.

-- 003의 ensure_partitions()를 바꾼다. 그 날짜의 행이 이미 DEFAULT 파티션에 들어가 있으면
-- PostgreSQL이 새 파티션 생성을 거부한다(같은 범위의 행이 두 곳에 있게 되므로).
-- 그러면 매시간 실패해 삭제까지 멈추므로, DEFAULT의 행을 새 파티션으로 옮긴 뒤 붙인다.
CREATE OR REPLACE FUNCTION ensure_partitions(days_ahead integer DEFAULT 3)
RETURNS SETOF text
LANGUAGE plpgsql
AS $$
DECLARE
    today     date := (now() AT TIME ZONE 'UTC')::date;
    day       date;
    part_name text;
    lower_ts  timestamptz;
    upper_ts  timestamptz;
BEGIN
    FOR i IN 0..days_ahead LOOP
        day := today + i;
        part_name := format('post_events_%s', to_char(day, 'YYYYMMDD'));
        CONTINUE WHEN to_regclass(part_name) IS NOT NULL;
        -- 경계는 UTC 자정이다. 세션 시간대가 달라도 같은 범위가 된다.
        lower_ts := day::timestamp AT TIME ZONE 'UTC';
        upper_ts := (day + 1)::timestamp AT TIME ZONE 'UTC';
        -- 옮기는 동안 consumer가 DEFAULT에 같은 날짜의 행을 또 넣지 못하게 막는다. 읽기는 된다.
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

-- 보존: 오늘(UTC)과 그 앞 retain_days일은 남기고, 더 오래된 하루 파티션을 지운다.
-- DELETE가 아니라 DROP이라 테이블 파일이 바로 사라져 디스크가 그 자리에서 돌아온다.
-- DETACH ... CONCURRENTLY는 쓰지 못한다: DEFAULT 파티션이 있는 테이블에서는 PostgreSQL이 거부한다.
-- 그래서 부모 테이블을 잠깐 잠그는 DROP을 쓴다. DEFAULT 파티션과 롤업(post_counts_minute)은 건드리지 않는다.
CREATE FUNCTION maintain_partitions(retain_days integer DEFAULT 3)
RETURNS TABLE (action text, partition_name text)
LANGUAGE plpgsql
-- DROP은 consumer 트랜잭션이 끝나길 기다리고, 그동안 뒤에 온 INSERT도 줄을 선다.
-- 5초 안에 잠금을 못 얻으면 포기한다. 다음 시간에 다시 시도한다.
SET lock_timeout = '5s'
AS $$
DECLARE
    oldest_kept date := (now() AT TIME ZONE 'UTC')::date - retain_days;
BEGIN
    -- 0이나 음수면 오늘 파티션까지 지울 수 있다. 실수로 넣은 값은 거부한다.
    IF retain_days < 1 THEN
        RAISE EXCEPTION 'retain_days는 1 이상이어야 한다: %', retain_days;
    END IF;

    action := 'create';
    FOR partition_name IN SELECT ensure_partitions() LOOP
        RETURN NEXT;
    END LOOP;

    action := 'drop';
    FOR partition_name IN
        SELECT c.relname
        FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
        WHERE i.inhparent = 'post_events'::regclass
          AND c.relname ~ '^post_events_[0-9]{8}$'
          AND to_date(right(c.relname, 8), 'YYYYMMDD') < oldest_kept
        ORDER BY c.relname
    LOOP
        EXECUTE format('DROP TABLE %I', partition_name);
        RETURN NEXT;
    END LOOP;
END;
$$;
