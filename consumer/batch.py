"""배치 하나를 DB 트랜잭션 하나로 적재한다 (ADR-007 consumer 2).

순서: 이벤트 INSERT → 새로 들어간 행만 롤업 +N → DLQ 전송 확인 → offset UPSERT → COMMIT.
데이터와 offset이 같은 트랜잭션이라 함께 살거나 함께 사라진다. failover로 트랜잭션이 사라지면
offset도 사라져, 다음에 이전 위치부터 다시 읽는다. 같은 배치를 다시 처리해도 결과는 같다.
"""

import base64
import json
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb

from consumer.rows import account_event_params, post_event_params

SQL_DIR = Path(__file__).parent / "sql"
INSERT_POST_EVENT = (SQL_DIR / "insert_post_event.sql").read_text()
INSERT_ACCOUNT_EVENT = (SQL_DIR / "insert_account_event.sql").read_text()
ADD_ROLLUP = (SQL_DIR / "add_rollup.sql").read_text()
SAVE_OFFSET = (SQL_DIR / "save_offset.sql").read_text()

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


def process_batch(conn: psycopg.Connection, records: list[Record], send_dlq) -> None:
    """records를 한 트랜잭션으로 적재한다.

    send_dlq(list[dict])는 DLQ 메시지가 Kafka에 들어갈 때까지 기다렸다가 돌아와야 한다.
    COMMIT보다 먼저 부르는 이유: 커밋 뒤에 DLQ 전송이 실패하면 offset은 이미 넘어가
    메시지가 사라진다.
    전송 뒤 커밋이 실패하면 DLQ에 같은 메시지가 두 번 갈 수 있지만, 버려지는 것보다 낫다.
    """
    added = Counter()  # (minute, operation) → 새로 들어간 행 수
    next_offsets = {}  # (topic, partition) → 다음 offset
    dead_letters = []
    with conn.transaction():
        for record in records:
            next_offsets[(record.topic, record.partition)] = record.offset + 1
            try:
                # 메시지마다 savepoint를 둔다. 한 건이 제약을 어겨도 배치 전체가 취소되지 않는다.
                with conn.transaction():
                    inserted = apply_message(conn, json.loads(record.value))
            except MESSAGE_ERRORS as exc:
                dead_letters.append(dead_letter(record, exc))
                continue
            if inserted is not None:
                added[inserted] += 1
        for (minute, operation), count in added.items():
            conn.execute(ADD_ROLLUP, {"minute": minute, "operation": operation, "added": count})
        if dead_letters:
            send_dlq(dead_letters)
        for (topic, partition), next_offset in next_offsets.items():
            conn.execute(
                SAVE_OFFSET, {"topic": topic, "partition": partition, "next_offset": next_offset}
            )


def apply_message(conn: psycopg.Connection, envelope: dict):
    """봉투 하나를 INSERT한다. 게시물 이벤트가 새로 들어갔으면 (minute, operation)을 돌려준다."""
    if envelope["kind"] == "commit":
        params = post_event_params(envelope)
        params["record"] = Jsonb(params["record"]) if params["record"] is not None else None
        row = conn.execute(INSERT_POST_EVENT, params).fetchone()
        return (row[0], row[1]) if row else None
    if envelope["kind"] == "account":
        params = account_event_params(envelope)
        params["payload"] = Jsonb(params["payload"])
        conn.execute(INSERT_ACCOUNT_EVENT, params)
        return None
    raise ValueError(f"unknown kind {envelope['kind']!r}")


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
