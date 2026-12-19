-- 이벤트 로그, 분 단위 롤업, 계정 이벤트 (ADR-004, ADR-005, ADR-008, ADR-009).

-- 게시물 이벤트 1건 = 1행. create·update·delete를 모두 쌓는다 (ADR-008).
-- 멱등 키는 (uri, rev): rev는 PDS가 발급해서 어느 Jetstream 인스턴스에서 받아도 같다.
-- rev_time은 rev(TID)에서 뽑은 시각이다. 파티션 테이블의 PK에는 파티션 키가 들어가야 해서 PK에 넣었지만,
-- rev에서 계산되는 값이라 유일성은 (uri, rev)와 같다. 수신 시각으로 파티션하면 재처리 때 값이 바뀌어
-- 같은 이벤트가 다른 파티션으로 들어가 중복이 통과한다. 그래서 수신 시각을 쓰지 않는다.
CREATE TABLE post_events (
    uri             text        NOT NULL,
    rev             text        NOT NULL,
    rev_time        timestamptz NOT NULL,
    did             text        NOT NULL,
    rkey            text        NOT NULL,
    operation       text        NOT NULL CHECK (operation IN ('create', 'update', 'delete')),
    cid             text,                   -- delete에는 없다
    record          jsonb,                  -- 원본 그대로. delete에는 없다
    created_at      timestamptz,            -- record.createdAt. 클라이언트가 넣는 값이라 믿지 않는다
    langs           text[],
    hashtags        text[],
    source_seq      bigint      NOT NULL,   -- 디버깅용. 인스턴스마다 달라서 키로 쓰지 않는다
    source_time_us  bigint      NOT NULL,
    received_at     timestamptz NOT NULL,   -- producer 수신 시각. 지연 측정용
    inserted_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (uri, rev, rev_time)
) PARTITION BY RANGE (rev_time);

-- 범위 밖 rev_time(시계가 틀어진 PDS 등)이 갈 곳. 여기에 행이 생기면 알림 대상이다 (ADR-009).
-- 하루 단위 파티션은 003의 ensure_partitions()가 만든다.
CREATE TABLE post_events_default PARTITION OF post_events DEFAULT;

-- 분당 이벤트 수. consumer가 INSERT ... RETURNING으로 "새로 들어간 행"만 세어 +1 한다.
-- 같은 메시지를 다시 처리해도 INSERT가 충돌로 건너뛰어지므로 두 번 세지 않는다 (CLAUDE.md §4-1).
-- minute은 rev_time 기준이다. 수신 시각을 쓰면 재처리 때 다른 분에 더해질 수 있다.
CREATE TABLE post_counts_minute (
    minute     timestamptz NOT NULL,
    operation  text        NOT NULL CHECK (operation IN ('create', 'update', 'delete')),
    events     bigint      NOT NULL CHECK (events >= 0),
    PRIMARY KEY (minute, operation)
);

-- 계정·identity 이벤트 기록만 한다. 계정 삭제에 따른 게시물 처리는 범위 밖이다 (ADR-004).
-- rev가 없어서 (did, source_time_us)를 키로 쓴다. time_us는 같은 이벤트면 재전송돼도 같다.
CREATE TABLE account_events (
    did             text        NOT NULL,
    source_time_us  bigint      NOT NULL,
    kind            text        NOT NULL CHECK (kind IN ('account', 'identity')),
    payload         jsonb       NOT NULL,   -- 원본 account/identity 객체
    source_seq      bigint      NOT NULL,
    received_at     timestamptz NOT NULL,
    inserted_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (did, source_time_us)
);
