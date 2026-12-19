-- 이벤트 1건. 이미 있으면(같은 uri, rev) 건너뛴다 (ADR-008).
-- RETURNING은 "실제로 들어간 행"에만 값을 돌려준다. 롤업은 이 값만 센다 (CLAUDE.md §4-1).
INSERT INTO post_events (
    uri, rev, rev_time, did, rkey, operation, cid, record, created_at, langs, hashtags,
    source_seq, source_time_us, received_at
) VALUES (
    %(uri)s, %(rev)s, %(rev_time)s, %(did)s, %(rkey)s, %(operation)s, %(cid)s, %(record)s,
    %(created_at)s, %(langs)s, %(hashtags)s, %(source_seq)s, %(source_time_us)s, %(received_at)s
)
ON CONFLICT DO NOTHING
RETURNING date_trunc('minute', rev_time) AS minute, operation
