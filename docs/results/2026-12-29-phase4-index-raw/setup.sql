-- 12시간치 가짜 게시물 120만 행(1시간 10만 행)을 src에 만든다. 계정과 해시태그는 소수에 몰리게 한다.
SELECT setseed(0.42);
CREATE UNLOGGED TABLE src AS
SELECT g AS id,
       'at://did:plc:' || did || '/app.bsky.feed.post/' || substr(md5(g::text), 1, 13) AS uri,
       substr(md5('r' || g), 1, 13) AS rev,
       timestamptz '2026-12-01 00:00+00' + g * interval '0.036 s' AS rev_time,
       'did:plc:' || did AS did,
       'create' AS operation,
       jsonb_build_object('text', (SELECT string_agg(md5(g || 'x' || i), '') FROM generate_series(1, 14) i)) AS record,
       CASE WHEN g % 6 < 5 THEN ARRAY[(ARRAY['en', 'en', 'ja', 'pt', 'ko'])[1 + g % 6]] END AS langs,
       -- 7건 중 1건에 해시태그 1~2개
       CASE WHEN g % 7 = 0 THEN ARRAY['tag' || (20000 * power(random(), 3))::int, 'tag' || (20000 * power(random(), 3))::int] END AS hashtags
FROM (SELECT g, substr(md5(((100000 * power(random(), 2))::int)::text), 1, 24) AS did FROM generate_series(0, 1199999) g) s;
CREATE INDEX ON src (id);

CREATE TABLE posts (LIKE src, PRIMARY KEY (uri, rev, rev_time)) PARTITION BY RANGE (rev_time);
DO $$
DECLARE t timestamptz;
BEGIN
    FOR t IN SELECT generate_series(timestamptz '2026-12-01 00:00+00', '2026-12-01 11:00+00', '1 hour') LOOP
        EXECUTE format('CREATE TABLE %I PARTITION OF posts FOR VALUES FROM (%L) TO (%L) WITH (autovacuum_enabled = off)',
                       'posts_' || to_char(t AT TIME ZONE 'UTC', 'HH24'), t, t + interval '1 hour');
    END LOOP;
END $$;
INSERT INTO posts SELECT * FROM src;

-- consumer처럼 500행마다 커밋하며 넣는다.
CREATE PROCEDURE load_batches(first_id int, last_id int) LANGUAGE plpgsql AS $$
BEGIN
    FOR i IN first_id..last_id BY 500 LOOP
        INSERT INTO posts SELECT * FROM src WHERE id BETWEEN i AND i + 499 ON CONFLICT DO NOTHING;
        COMMIT;
    END LOOP;
END $$;
VACUUM ANALYZE posts;
