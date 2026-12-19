-- 위치(커서·offset)와 유실 기록 테이블 (ADR-003, ADR-007, ADR-008).
-- 이 테이블들이 "어디까지 확실히 처리했나"의 유일한 출처다. Kafka 쪽 offset은 모니터링용일 뿐이다.

-- producer의 Jetstream 커서. 값 = 아직 Kafka ack가 안 온 가장 작은 seq - 1 (ADR-007).
-- source는 엔드포인트 이름이다. seq는 인스턴스마다 달라서 엔드포인트별로 따로 둔다 (ADR-003).
CREATE TABLE ingest_cursor (
    source      text        PRIMARY KEY,
    cursor_seq  bigint      NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now()
);

-- consumer가 다음에 읽을 offset. 데이터와 같은 트랜잭션에서 UPSERT한다 (ADR-007).
-- failover로 트랜잭션이 사라지면 offset도 함께 사라져, 이전 위치부터 다시 읽는다.
CREATE TABLE consumer_offsets (
    topic        text        NOT NULL,
    partition    integer     NOT NULL,
    next_offset  bigint      NOT NULL CHECK (next_offset >= 0),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (topic, partition)
);

-- 36시간 되감기 한도를 넘어 건너뛴 구간. 유실을 숨기지 않는다 (ADR-003, CLAUDE.md §4-5).
CREATE TABLE ingest_gaps (
    detected_at  timestamptz PRIMARY KEY,
    source       text        NOT NULL,
    last_cursor  bigint      NOT NULL,  -- 우리가 가진 마지막 커서
    new_floor    bigint      NOT NULL   -- 서버가 알려 준 새 하한. 이 사이가 유실 구간이다
);
