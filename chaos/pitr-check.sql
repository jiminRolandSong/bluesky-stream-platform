-- 복구한 DB가 목표 시각의 운영 DB와 같은지 비교할 값 (Phase 5).
-- 1) 복구한 DB에서 target만 주고 실행하면 cutoff와 지문이 나온다.
-- 2) 운영 DB에서 같은 target과 그 cutoff를 주고 실행한다. 지문이 같으면 행이 하나도 다르지 않다.
--
-- cutoff로 자를 수 있는 이유: 저장은 consumer 하나가 트랜잭션을 하나씩 순서대로 한다. 그래서
-- inserted_at(트랜잭션 시작 시각)이 cutoff 이하인 행은 모두 복구 시점 전에 커밋됐다.
-- 최근 3시간만 본다. 그래야 운영에서도 1시간 파티션 몇 개만 읽는다 (ADR-009).
\if :{?cutoff}
\else
SELECT max(inserted_at) AS cutoff FROM post_events
WHERE rev_time >= :'target'::timestamptz - interval '3 hours'
  AND rev_time < :'target'::timestamptz + interval '1 hour' \gset
\endif

\echo '== cutoff (마지막으로 복구된 저장)와 목표 시각까지의 차이'
SELECT :'cutoff' AS cutoff, :'target'::timestamptz - :'cutoff'::timestamptz AS before_target;

\echo '== 지문'
SELECT date_trunc('hour', rev_time) AS hour, count(*) AS events,
       sum(hashtextextended(uri || ' ' || rev, 0)::numeric) AS fingerprint
FROM post_events
WHERE rev_time >= date_trunc('hour', :'target'::timestamptz) - interval '3 hours'
  AND rev_time < :'target'::timestamptz + interval '1 hour'
  AND inserted_at <= :'cutoff'::timestamptz
GROUP BY 1 ORDER BY 1;

\echo '== 롤업이 행 수와 다른 분 (0이어야 한다)'
SELECT count(*) AS wrong_minutes FROM (
    SELECT date_trunc('minute', rev_time) AS minute, operation, count(*) AS events
    FROM post_events
    WHERE rev_time >= date_trunc('hour', :'target'::timestamptz) - interval '3 hours'
      AND rev_time < date_trunc('hour', :'target'::timestamptz)
    GROUP BY 1, 2
) AS counted
FULL JOIN (
    SELECT minute, operation, events FROM post_counts_minute
    WHERE minute >= date_trunc('hour', :'target'::timestamptz) - interval '3 hours'
      AND minute < date_trunc('hour', :'target'::timestamptz)
) AS rollup USING (minute, operation)
WHERE counted.events IS DISTINCT FROM rollup.events;

\echo '== 이어서 수집할 위치'
SELECT source, cursor_seq, updated_at FROM ingest_cursor;
SELECT topic, partition, next_offset, updated_at FROM consumer_offsets ORDER BY 1, 2;
