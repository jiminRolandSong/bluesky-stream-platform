"""producer가 DB에 쓰는 것: 커서와 유실 구간 (ADR-003, ADR-007). SQL은 sql/ 폴더에 있다.

async 연결을 쓴다. DB를 기다리는 동안에도 Jetstream 수신은 계속 돌아야 한다(ADR-007 producer 4).
"""

from pathlib import Path

import psycopg

SQL_DIR = Path(__file__).parent / "sql"
LOAD_CURSOR = (SQL_DIR / "load_cursor.sql").read_text()
SAVE_CURSOR = (SQL_DIR / "save_cursor.sql").read_text()
RECORD_GAP = (SQL_DIR / "record_gap.sql").read_text()


async def connect(url: str) -> psycopg.AsyncConnection:
    # 문장마다 바로 커밋한다. 커서 저장은 한 줄짜리 UPSERT라 트랜잭션으로 묶을 것이 없다.
    return await psycopg.AsyncConnection.connect(url, autocommit=True)


async def load_cursor(conn: psycopg.AsyncConnection, source: str) -> int | None:
    result = await conn.execute(LOAD_CURSOR, {"source": source})
    row = await result.fetchone()
    return row[0] if row else None


async def save_cursor(conn: psycopg.AsyncConnection, source: str, cursor_seq: int) -> None:
    await conn.execute(SAVE_CURSOR, {"source": source, "cursor_seq": cursor_seq})


async def record_gap(
    conn: psycopg.AsyncConnection, source: str, last_cursor: int, new_floor: int
) -> None:
    await conn.execute(
        RECORD_GAP, {"source": source, "last_cursor": last_cursor, "new_floor": new_floor}
    )
