"""DB가 끊긴 뒤 다시 붙는 순서의 시험 (ADR-007, consumer/main.py의 recover)."""

import psycopg
import pytest

from consumer import main
from consumer.config import DB_CONNECT_TIMEOUT_S


@pytest.fixture
def app(monkeypatch):
    monkeypatch.setattr(main, "DB_RETRY_WAIT_S", 0)
    app = object.__new__(main.ConsumerApp)  # __init__은 Kafka와 DB에 붙으므로 건너뛴다
    app.stopping = False
    return app


def test_recover_retries_until_offsets_are_read(app, monkeypatch):
    """접속 실패와 접속 직후 끊김을 모두 견디고, offset을 읽은 뒤에야 끝난다."""
    calls = []

    def connect(*_, connect_timeout, **__):
        assert connect_timeout == DB_CONNECT_TIMEOUT_S
        calls.append("connect")
        if len(calls) == 1:
            raise psycopg.OperationalError("connection timeout expired")
        return f"conn{len(calls)}"

    def seek():
        calls.append("seek")
        if calls.count("seek") == 1:
            raise psycopg.OperationalError("server closed the connection")

    monkeypatch.setattr(main.psycopg, "connect", connect)
    monkeypatch.setattr(app, "seek_to_db_offsets", seek, raising=False)
    app.recover()
    assert calls == ["connect", "connect", "seek", "connect", "seek"]
    assert app.conn == "conn4"
