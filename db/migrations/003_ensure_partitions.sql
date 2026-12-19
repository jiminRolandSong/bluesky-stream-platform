-- post_events의 하루 단위 파티션을 오늘(UTC)부터 며칠 앞까지 미리 만든다 (ADR-009).
-- 몇 번 불러도 결과가 같다: 이미 있는 파티션은 건너뛴다. 만든 파티션 이름을 돌려준다.
--
-- 보존(3일 지난 파티션 DETACH CONCURRENTLY + DROP)은 여기에 넣지 않는다.
-- DETACH ... CONCURRENTLY는 트랜잭션 블록과 함수 안에서 실행할 수 없어서, 함수 하나로는 못 한다.
-- 보존은 Phase 4에서 CronJob 스크립트로 만든다 (PR 설명의 "결정 필요" 참고).
CREATE FUNCTION ensure_partitions(days_ahead integer DEFAULT 3)
RETURNS SETOF text
LANGUAGE plpgsql
AS $$
DECLARE
    today     date := (now() AT TIME ZONE 'UTC')::date;
    day       date;
    part_name text;
BEGIN
    FOR i IN 0..days_ahead LOOP
        day := today + i;
        part_name := format('post_events_%s', to_char(day, 'YYYYMMDD'));
        -- to_regclass는 테이블이 없으면 NULL을 돌려준다. 있으면 건너뛴다.
        IF to_regclass(part_name) IS NULL THEN
            -- 경계를 UTC 자정으로 명시한다. 세션 시간대가 달라도 같은 범위가 된다.
            EXECUTE format(
                'CREATE TABLE %I PARTITION OF post_events FOR VALUES FROM (%L) TO (%L)',
                part_name,
                day::timestamp AT TIME ZONE 'UTC',
                (day + 1)::timestamp AT TIME ZONE 'UTC'
            );
            RETURN NEXT part_name;
        END IF;
    END LOOP;
END;
$$;

-- 마이그레이션 시점에 바로 한 번 만든다. 이후에는 CronJob이 1시간마다 부른다(Phase 4).
SELECT ensure_partitions();
