"""PostgreSQL이 필요한 테스트의 공통 준비.

TEST_DATABASE_URL이 있으면 시험용 스키마를 새로 만들고 db/migrations/를 그대로 적용한다.
운영과 같은 SQL로 시험해야 의미가 있다. 없으면 DB 테스트는 건너뛴다(로컬에서 단위 테스트만 돌릴 때).
"""

import os
import uuid
from pathlib import Path

import psycopg
import pytest

MIGRATIONS = sorted((Path(__file__).parent.parent / "db" / "migrations").glob("*.sql"))
TABLES = [
    "post_events",
    "post_counts_minute",
    "account_events",
    "ingest_cursor",
    "consumer_offsets",
    "ingest_gaps",
]


@pytest.fixture(scope="session")
def db_url():
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL이 없어 DB 테스트를 건너뛴다")
    schema = f"test_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute(f"CREATE SCHEMA {schema}")
        conn.execute(f"SET search_path TO {schema}")
        for migration in MIGRATIONS:
            conn.execute(migration.read_text())
    # 이후 연결은 모두 이 스키마를 먼저 본다. libpq의 options로 search_path를 넘긴다.
    yield f"{url}{'&' if '?' in url else '?'}options=-csearch_path%3D{schema}"
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute(f"DROP SCHEMA {schema} CASCADE")


@pytest.fixture
def db(db_url):
    """테스트마다 빈 테이블에서 시작한다."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        conn.execute(f"TRUNCATE {', '.join(TABLES)}")
        yield conn
