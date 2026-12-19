"""producer가 DB에 쓰는 것: 커서와 유실 구간 (ADR-003, ADR-007). SQL은 sql/ 폴더에 있다."""

from pathlib import Path

import psycopg

SQL_DIR = Path(__file__).parent / "sql"
LOAD_CURSOR = (SQL_DIR / "load_cursor.sql").read_text()
SAVE_CURSOR = (SQL_DIR / "save_cursor.sql").read_text()
RECORD_GAP = (SQL_DIR / "record_gap.sql").read_text()


def connect(url: str) -> psycopg.Connection:
    # 문장마다 바로 커밋한다. 커서 저장은 한 줄짜리 UPSERT라 트랜잭션으로 묶을 것이 없다.
    return psycopg.connect(url, autocommit=True)


def load_cursor(conn: psycopg.Connection, source: str) -> int | None:
    row = conn.execute(LOAD_CURSOR, {"source": source}).fetchone()
    return row[0] if row else None


def save_cursor(conn: psycopg.Connection, source: str, cursor_seq: int) -> None:
    conn.execute(SAVE_CURSOR, {"source": source, "cursor_seq": cursor_seq})


def record_gap(conn: psycopg.Connection, source: str, last_cursor: int, new_floor: int) -> None:
    conn.execute(RECORD_GAP, {"source": source, "last_cursor": last_cursor, "new_floor": new_floor})
