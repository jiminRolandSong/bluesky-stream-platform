-- 계정·identity 이벤트 기록. 이미 있으면 건너뛴다 (ADR-004, ADR-008).
INSERT INTO account_events (did, source_time_us, kind, payload, source_seq, received_at)
VALUES (%(did)s, %(source_time_us)s, %(kind)s, %(payload)s, %(source_seq)s, %(received_at)s)
ON CONFLICT DO NOTHING
