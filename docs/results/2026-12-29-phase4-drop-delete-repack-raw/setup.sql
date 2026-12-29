-- 4일치 가짜 게시물 80만 행(하루 20만 행)을 같은 내용으로 만든다. 가장 오래된 하루를 지우는 것이 실험이다.
-- autovacuum을 끈다: 재는 중간에 끼어들면 실행마다 값이 달라진다.
DROP TABLE IF EXISTS src, hourly, single;
CREATE UNLOGGED TABLE src AS
SELECT 'at://did:plc:' || substr(md5((g % 50000)::text), 1, 24) || '/app.bsky.feed.post/' || substr(md5(g::text), 1, 13) AS uri,
       substr(md5('r' || g), 1, 13) AS rev,
       timestamptz '2026-12-01 00:00+00' + g * interval '0.432 s' AS rev_time,
       'did:plc:' || substr(md5((g % 50000)::text), 1, 24) AS did,
       'create' AS operation,
       jsonb_build_object('text', (SELECT string_agg(md5(g || 'x' || i), '') FROM generate_series(1, 20) i)) AS record
FROM generate_series(0, 799999) g;

-- 1시간 파티션 테이블 (운영과 같은 모양)
CREATE TABLE hourly (LIKE src, PRIMARY KEY (uri, rev, rev_time)) PARTITION BY RANGE (rev_time);
DO $$
DECLARE t timestamptz;
BEGIN
    FOR t IN SELECT generate_series(timestamptz '2026-12-01 00:00+00', '2026-12-04 23:00+00', '1 hour') LOOP
        EXECUTE format('CREATE TABLE %I PARTITION OF hourly FOR VALUES FROM (%L) TO (%L) WITH (autovacuum_enabled = off)',
                       'hourly_' || to_char(t AT TIME ZONE 'UTC', 'YYYYMMDDHH24'), t, t + interval '1 hour');
    END LOOP;
END $$;
-- 파티션 없는 테이블
CREATE TABLE single (LIKE src, PRIMARY KEY (uri, rev, rev_time)) WITH (autovacuum_enabled = off);
INSERT INTO hourly SELECT * FROM src;
INSERT INTO single SELECT * FROM src;
VACUUM ANALYZE hourly, single;
CHECKPOINT;
