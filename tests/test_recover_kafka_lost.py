"""Kafka를 잃은 뒤 커서를 되돌리는 SQL의 시험 (db/recover-kafka-lost.sql)."""

from pathlib import Path

import psycopg
import pytest

RECOVER = (Path(__file__).parent.parent / "db" / "recover-kafka-lost.sql").read_text()


def store(db, seq: int, minutes_ago: float) -> None:
    """minutes_ago분 전에 저장한 이벤트 한 건."""
    db.execute(
        """
        INSERT INTO post_events (uri, rev, rev_time, did, rkey, operation, source_seq,
                                 source_time_us, received_at, inserted_at)
        VALUES (%(uri)s, 'r', now(), 'did:plc:a', 'k', 'delete', %(seq)s, 0, now(),
                now() - %(ago)s * interval '1 minute')
        """,
        {"uri": f"at://did:plc:a/app.bsky.feed.post/{seq}", "seq": seq, "ago": minutes_ago},
    )


def stop(db, cursor: int, offsets_minutes_ago: list[float]) -> None:
    """파티션마다 마지막으로 저장한 시각이 다르게 멈춘 상태."""
    db.execute("INSERT INTO ingest_cursor (source, cursor_seq) VALUES ('us-east', %s)", [cursor])
    for partition, ago in enumerate(offsets_minutes_ago):
        db.execute(
            "INSERT INTO consumer_offsets VALUES ('jetstream.events', %s, 500,"
            " now() - %s * interval '1 minute')",
            [partition, ago],
        )


def cursor(db) -> int:
    return db.execute("SELECT cursor_seq FROM ingest_cursor").fetchone()[0]


def test_rewinds_before_the_partition_that_stopped_first(db):
    store(db, 100, minutes_ago=35)
    store(db, 200, minutes_ago=25)  # 가장 먼저 멈춘 파티션(20분 전)보다 10분 앞 안쪽
    store(db, 300, minutes_ago=1)
    stop(db, cursor=400, offsets_minutes_ago=[1, 20, 1])
    db.execute(RECOVER)
    assert cursor(db) == 200
    assert db.execute("SELECT count(*) FROM consumer_offsets").fetchone()[0] == 0


def test_never_moves_the_cursor_forward(db):
    store(db, 200, minutes_ago=2)
    stop(db, cursor=150, offsets_minutes_ago=[1])
    db.execute(RECOVER)
    assert cursor(db) == 150


def test_changes_nothing_when_no_event_was_stored_in_the_window(db):
    store(db, 100, minutes_ago=60)
    stop(db, cursor=400, offsets_minutes_ago=[1])
    with pytest.raises(psycopg.errors.NotNullViolation):
        db.execute(RECOVER)
    db.execute("ROLLBACK")
    assert cursor(db) == 400
    assert db.execute("SELECT count(*) FROM consumer_offsets").fetchone()[0] == 1
