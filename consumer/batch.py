"""배치 하나를 DB 트랜잭션 하나로 적재한다 (ADR-007 consumer 2).

순서: 건너뛴 구간 기록 → 이벤트 INSERT → 새로 들어간 행만 롤업 +N → DLQ 전송 확인 → offset UPSERT
→ COMMIT.
데이터와 offset이 같은 트랜잭션이라 함께 살거나 함께 사라진다. failover로 트랜잭션이 사라지면
offset도 사라져, 다음에 이전 위치부터 다시 읽는다. 같은 배치를 다시 처리해도 결과는 같다.
"""

import base64
import json
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb

from common.jsonlog import log
from consumer.rows import account_event_params, post_event_params

SQL_DIR = Path(__file__).parent / "sql"
INSERT_POST_EVENT = (SQL_DIR / "insert_post_event.sql").read_text()
INSERT_ACCOUNT_EVENT = (SQL_DIR / "insert_account_event.sql").read_text()
ADD_ROLLUP = (SQL_DIR / "add_rollup.sql").read_text()
SAVE_OFFSET = (SQL_DIR / "save_offset.sql").read_text()
LOAD_OFFSETS = (SQL_DIR / "load_offsets.sql").read_text()
RECORD_GAP = (SQL_DIR / "record_gap.sql").read_text()

# 메시지 하나만의 문제(형식 오류, 제약 위반)로 보는 예외. 이것들은 DLQ로 보내고 배치는 계속한다.
# 연결 끊김(OperationalError) 같은 나머지는 배치 전체를 실패시켜 다시 처리하게 한다.
MESSAGE_ERRORS = (
    ValueError,
    KeyError,
    TypeError,
    psycopg.errors.DataError,
    psycopg.errors.IntegrityError,
)


@dataclass(frozen=True)
class Record:
    """Kafka 메시지에서 필요한 것만. confluent_kafka.Message 대신 이걸 받아 시험하기 쉽게 한다."""

    topic: str
    partition: int
    offset: int
    value: bytes


@dataclass
class BatchResult:
    """커밋한 배치의 요약. 지표는 커밋이 끝난 뒤 이 값으로만 센다."""

    outcomes: Counter = field(default_factory=Counter)  # inserted, duplicate, account, dlq → 건수
    inserted_times_us: list[int] = field(default_factory=list)  # 새로 저장한 게시물의 이벤트 시각
    last_times_us: dict[int, int] = field(default_factory=dict)  # partition → 마지막 이벤트 시각
    next_offsets: dict[tuple[str, int], int] = field(default_factory=dict)
    lost_messages: int = 0


def process_batch(conn: psycopg.Connection, records: list[Record], send_dlq) -> BatchResult:
    """records를 한 트랜잭션으로 적재하고 요약을 돌려준다.

    send_dlq(list[dict])는 DLQ 메시지가 Kafka에 들어갈 때까지 기다렸다가 돌아와야 한다.
    COMMIT보다 먼저 부르는 이유: 커밋 뒤에 DLQ 전송이 실패하면 offset은 이미 넘어가
    메시지가 사라진다.
    전송 뒤 커밋이 실패하면 DLQ에 같은 메시지가 두 번 갈 수 있지만, 버려지는 것보다 낫다.
    """
    added = Counter()  # (minute, operation) → 새로 들어간 행 수
    result = BatchResult()
    dead_letters = []
    with conn.transaction():
        result.lost_messages = record_gaps(conn, records)
        for record, envelope, inserted in insert_records(conn, records):
            result.next_offsets[(record.topic, record.partition)] = record.offset + 1
            if isinstance(envelope, Exception):
                dead_letters.append(dead_letter(record, envelope))
                result.outcomes["dlq"] += 1
                continue
            result.last_times_us[record.partition] = envelope["source_time_us"]
            if envelope["kind"] == "account":
                result.outcomes["account"] += 1
            elif inserted is None:
                result.outcomes["duplicate"] += 1
            else:
                result.outcomes["inserted"] += 1
                result.inserted_times_us.append(envelope["source_time_us"])
                added[inserted] += 1
        for (minute, operation), count in added.items():
            conn.execute(ADD_ROLLUP, {"minute": minute, "operation": operation, "added": count})
        if dead_letters:
            send_dlq(dead_letters)
        for (topic, partition), next_offset in result.next_offsets.items():
            conn.execute(
                SAVE_OFFSET, {"topic": topic, "partition": partition, "next_offset": next_offset}
            )
    return result


def record_gaps(conn: psycopg.Connection, records: list[Record]) -> int:
    """DB가 기억하는 다음 offset에서 이어지지 않는 파티션이 있으면 유실 구간을 남긴다.

    consumer가 오래 멈추면 Kafka 보존 상한에 걸려 읽기 전 메시지가 지워지고, 클라이언트는 조용히
    남아 있는 가장 오래된 메시지로 건너뛴다(auto.offset.reset). 유실을 숨기지 않으려고 기록한다.
    반대로 읽던 곳이 있는데 0부터 다시 오면 Kafka가 빈 디스크로 새로 만들어진 것이다. 저장하기 전에
    사라진 메시지가 있었는지 알 수 없으므로 이것도 남긴다 (docs/runbooks/kafka-lost.md).
    새 Kafka가 이미 옛 offset보다 많이 쌓였으면 구별할 수 없어 남기지 못한다.
    offset 저장과 같은 트랜잭션이라, 같은 배치를 다시 처리해도 구간은 한 번만 남는다.
    건너뛴 메시지 수를 돌려준다. Kafka가 새로 만들어졌으면 수를 알 수 없어 파티션마다 1로 센다.
    """
    lost = 0
    first_offsets = {}  # (topic, partition) → 이 배치의 첫 offset
    for record in records:
        first_offsets.setdefault((record.topic, record.partition), record.offset)
    for topic in {topic for topic, _ in first_offsets}:
        for partition, expected in conn.execute(LOAD_OFFSETS, {"topic": topic}).fetchall():
            first = first_offsets.get((topic, partition), expected)
            recreated = first == 0 and expected > 0
            if first > expected or recreated:
                gap = {
                    "source": f"kafka:{topic}:{partition}",
                    "last_cursor": expected - 1,
                    "new_floor": first,
                }
                conn.execute(RECORD_GAP, gap)
                skipped = 1 if recreated else first - expected
                log("consumer_gap", lost=skipped, kafka_recreated=recreated, **gap)
                lost += skipped
    return lost


def insert_records(conn: psycopg.Connection, records: list[Record]) -> list[tuple]:
    """메시지를 모두 INSERT하고, 건마다 (record, 봉투 또는 예외, 롤업 키)를 돌려준다.

    롤업 키는 새로 들어간 게시물의 (minute, operation)이다. 중복이거나 계정 이벤트면 None이다.

    먼저 한꺼번에 보낸다. 한 건씩 보내면 건마다 DB를 3번(savepoint, INSERT, release) 오가서
    이벤트가 몰릴 때 밀린다. 한 건이라도 문제가 있으면 모두 되돌리고 한 건씩 다시 해서
    그 메시지만 골라낸다. 문제 메시지는 드물어서 느린 길은 가끔만 탄다.
    """
    try:
        with conn.transaction():
            return insert_together(conn, records)
    except MESSAGE_ERRORS:
        return [insert_alone(conn, record) for record in records]


def insert_alone(conn: psycopg.Connection, record: Record) -> tuple:
    """savepoint 안에서 한 건만 넣는다. 이 건이 제약을 어겨도 배치 전체가 취소되지 않는다."""
    try:
        with conn.transaction():
            return insert_together(conn, [record])[0]
    except MESSAGE_ERRORS as exc:
        return (record, exc, None)


def insert_together(conn: psycopg.Connection, records: list[Record]) -> list[tuple]:
    envelopes = [json.loads(record.value) for record in records]
    posts = [post_params(e) for e in envelopes if is_post(e)]
    accounts = [account_params(e) for e in envelopes if not is_post(e)]
    with conn.cursor() as cur:
        # executemany는 결과를 기다리지 않고 INSERT를 이어 보낸다. 결과는 보낸 순서대로 하나씩 온다.
        inserted = []
        if posts:
            cur.executemany(INSERT_POST_EVENT, posts, returning=True)
            inserted = [result.fetchone() for result in cur.results()]
        cur.executemany(INSERT_ACCOUNT_EVENT, accounts)
    post_results = iter(inserted)
    return [
        (record, envelope, next(post_results) if is_post(envelope) else None)
        for record, envelope in zip(records, envelopes, strict=True)
    ]


def is_post(envelope: dict) -> bool:
    if envelope["kind"] not in ("commit", "account"):
        raise ValueError(f"unknown kind {envelope['kind']!r}")
    return envelope["kind"] == "commit"


def post_params(envelope: dict) -> dict:
    params = post_event_params(envelope)
    params["record"] = Jsonb(params["record"]) if params["record"] is not None else None
    return params


def account_params(envelope: dict) -> dict:
    params = account_event_params(envelope)
    params["payload"] = Jsonb(params["payload"])
    return params


def dead_letter(record: Record, exc: Exception) -> dict:
    """DLQ 메시지: 원본 + 실패 사유 + 원본 위치(topic, partition, offset) (CLAUDE.md §4-4)."""
    return {
        "stage": "consumer",
        "reason": f"{type(exc).__name__}: {exc}",
        "topic": record.topic,
        "partition": record.partition,
        "offset": record.offset,
        "original_base64": base64.b64encode(record.value).decode(),
    }
