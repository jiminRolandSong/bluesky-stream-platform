-- DEFAULT 파티션의 보존 (ADR-009 정정 2026-12-25).
-- 일부 PDS는 rev를 시계가 아니라 순번으로 만든다. 그런 rev에서 뽑은 rev_time은 항상
-- 1970-01-01이라 하루 파티션에 못 들어가고 DEFAULT에 쌓인다. 004는 DEFAULT를 지우지 않아 디스크가 계속 찬다.

-- 매시간 지울 행을 찾을 때 테이블 전체를 읽지 않게 한다.
CREATE INDEX post_events_default_inserted_at_idx ON post_events_default (inserted_at);

-- 004의 함수에 마지막 단계(DEFAULT 정리)만 더한다. 나머지는 그대로다.
CREATE OR REPLACE FUNCTION maintain_partitions(retain_days integer DEFAULT 3)
RETURNS TABLE (action text, partition_name text)
LANGUAGE plpgsql
-- DROP은 consumer 트랜잭션이 끝나길 기다리고, 그동안 뒤에 온 INSERT도 줄을 선다.
-- 5초 안에 잠금을 못 얻으면 포기한다. 다음 시간에 다시 시도한다.
SET lock_timeout = '5s'
AS $$
DECLARE
    oldest_kept date := (now() AT TIME ZONE 'UTC')::date - retain_days;
    deleted     bigint;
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

    -- DEFAULT의 rev_time은 믿을 수 없으므로 우리가 저장한 시각(inserted_at)으로 센다.
    -- 최근 행까지 섞여 있어 DROP을 못 쓰고 DELETE한다. 빈 자리는 VACUUM 뒤 새 행이 다시 쓴다.
    -- 지운 행이 다시 오면 롤업이 두 번 센다. 재전송은 Jetstream 되감기 한도(36시간) 안에서만 오므로 3일이면 안전하다.
    DELETE FROM post_events_default
    WHERE inserted_at < oldest_kept::timestamp AT TIME ZONE 'UTC';
    GET DIAGNOSTICS deleted = ROW_COUNT;
    IF deleted > 0 THEN
        RAISE NOTICE 'post_events_default: % rows deleted', deleted;
        action := 'delete';
        partition_name := 'post_events_default';
        RETURN NEXT;
    END IF;
END;
$$;
