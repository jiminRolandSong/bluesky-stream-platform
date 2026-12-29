#!/bin/bash
# 마이그레이션 뒤 스키마가 ADR-008·009대로인지 확인한다. CI(kind)에서 돈다.
#   DATABASE_URL=postgresql://... bash db/verify.sh
# 시험 행은 한 트랜잭션 안에서 넣고 마지막에 ROLLBACK하므로 DB에 아무것도 남지 않는다.
set -euo pipefail

: "${DATABASE_URL:?DATABASE_URL을 설정한다}"

# ON_ERROR_STOP: 검사 하나라도 실패(RAISE EXCEPTION)하면 0이 아닌 코드로 끝난다.
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -q <<'SQL'
BEGIN;

-- 1. 지금부터 24시간 앞까지 모든 시간에 파티션이 있어야 한다. 없으면 그 행이 DEFAULT로 간다.
DO $$
DECLARE n integer;
BEGIN
    INSERT INTO post_events (uri, rev, rev_time, did, rkey, operation, source_seq, source_time_us, received_at)
    SELECT 'at://did:plc:test/app.bsky.feed.post/h' || h, '3lverifyhour' || h, now() + h * interval '1 hour',
           'did:plc:test', 'h' || h, 'create', h, 0, now()
    FROM generate_series(0, 24) h;
    SELECT count(*) INTO n FROM post_events_default WHERE rev LIKE '3lverifyhour%';
    IF n > 0 THEN RAISE EXCEPTION '앞으로 24시간 중 %시간에 파티션이 없음', n; END IF;
    RAISE NOTICE 'ok: 앞으로 24시간의 파티션이 모두 있음';
END $$;

-- 2. ensure_partitions()를 다시 불러도 새로 만드는 것이 없어야 한다(멱등).
DO $$
BEGIN
    IF EXISTS (SELECT ensure_partitions()) THEN
        RAISE EXCEPTION 'ensure_partitions()가 두 번째 호출에서 파티션을 또 만듦';
    END IF;
    RAISE NOTICE 'ok: ensure_partitions() 멱등';
END $$;

-- 3. 같은 이벤트를 두 번 넣으면 두 번째는 건너뛴다. 멱등 키 (uri, rev) (ADR-008).
DO $$
DECLARE inserted integer;
BEGIN
    FOR attempt IN 1..2 LOOP
        INSERT INTO post_events (uri, rev, rev_time, did, rkey, operation, source_seq, source_time_us, received_at)
        VALUES ('at://did:plc:test/app.bsky.feed.post/1', '3lverify0000a', now(), 'did:plc:test', '1',
                'create', attempt, 0, now())
        ON CONFLICT DO NOTHING;
        GET DIAGNOSTICS inserted = ROW_COUNT;
        IF attempt = 1 AND inserted <> 1 THEN RAISE EXCEPTION '첫 INSERT가 들어가지 않음'; END IF;
        IF attempt = 2 AND inserted <> 0 THEN RAISE EXCEPTION '같은 (uri, rev)가 두 번 들어감'; END IF;
    END LOOP;
    RAISE NOTICE 'ok: 같은 (uri, rev) 두 번째 INSERT는 0행';
END $$;

-- 4. 1970년 rev_time은 전용 파티션으로, 10년 뒤 rev_time은 DEFAULT 파티션으로 가야 한다 (ADR-009).
DO $$
DECLARE part text;
BEGIN
    INSERT INTO post_events (uri, rev, rev_time, did, rkey, operation, source_seq, source_time_us, received_at)
    VALUES ('at://did:plc:test/app.bsky.feed.post/2', '3lverify0000b', now() + interval '10 years',
            'did:plc:test', '2', 'create', 3, 0, now()),
           ('at://did:plc:test/app.bsky.feed.post/3', '3lverify0000c', '1970-01-01 00:00+00',
            'did:plc:test', '3', 'create', 4, 0, now());
    SELECT tableoid::regclass::text INTO part FROM post_events WHERE rev = '3lverify0000b';
    IF part <> 'post_events_default' THEN RAISE EXCEPTION '10년 뒤 행이 % 에 들어감', part; END IF;
    SELECT tableoid::regclass::text INTO part FROM post_events WHERE rev = '3lverify0000c';
    IF part <> 'post_events_early' THEN RAISE EXCEPTION '1970년 행이 % 에 들어감', part; END IF;
    RAISE NOTICE 'ok: 파티션 라우팅 (1970년 → post_events_early, 10년 뒤 → DEFAULT)';
END $$;

ROLLBACK;
SQL
echo "OK"
