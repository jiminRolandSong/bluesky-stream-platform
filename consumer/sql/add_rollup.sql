-- 이 배치에서 새로 들어간 행 수만큼 분당 카운트를 더한다.
INSERT INTO post_counts_minute (minute, operation, events)
VALUES (%(minute)s, %(operation)s, %(added)s)
ON CONFLICT (minute, operation) DO UPDATE
SET events = post_counts_minute.events + EXCLUDED.events
