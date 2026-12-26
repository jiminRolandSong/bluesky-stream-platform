"""파티션 자동 관리 시험 (ADR-009, db/migrations/004_maintain_partitions.sql)."""

import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import psycopg
import pytest

TODAY = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)


def name(day: datetime) -> str:
    return f"post_events_{day:%Y%m%d}"


def add_partition(db, day: datetime) -> None:
    # 파티션 경계는 DDL이라 바인드 파라미터를 못 쓴다. 값은 테스트가 만든 날짜뿐이다.
    db.execute(
        f"CREATE TABLE {name(day)} PARTITION OF post_events "
        f"FOR VALUES FROM ('{day.isoformat()}') TO ('{(day + timedelta(days=1)).isoformat()}')"
    )


def add_event(db, rev: str, rev_time: datetime) -> None:
    db.execute(
        "INSERT INTO post_events (uri, rev, rev_time, did, rkey, operation, source_seq,"
        " source_time_us, received_at)"
        " VALUES (%s, %s, %s, 'did:plc:t', 'r', 'delete', 1, 0, now())",
        (f"at://{rev}", rev, rev_time),
    )


def location(db, rev: str) -> str:
    query = "SELECT tableoid::regclass::text FROM post_events WHERE rev = %s"
    return db.execute(query, (rev,)).fetchone()[0].split(".")[-1]


def exists(db, day: datetime) -> bool:
    return db.execute("SELECT to_regclass(%s)", (name(day),)).fetchone()[0] is not None


def test_drops_only_partitions_past_retention(db):
    expired, kept = TODAY - timedelta(days=4), TODAY - timedelta(days=3)
    add_partition(db, expired)
    add_partition(db, kept)
    db.execute("INSERT INTO post_counts_minute VALUES (%s, 'create', 5)", (expired,))

    rows = db.execute("SELECT * FROM maintain_partitions(3)").fetchall()

    assert ("drop", name(expired)) in rows
    assert not exists(db, expired)
    assert exists(db, kept) and exists(db, TODAY)
    # 롤업은 영구 보존이다.
    assert db.execute("SELECT sum(events) FROM post_counts_minute").fetchone()[0] == 5
    # 다시 불러도 할 일이 없다(멱등).
    assert db.execute("SELECT * FROM maintain_partitions(3)").fetchall() == []
    db.execute(f"DROP TABLE {name(kept)}")


def test_moves_rows_out_of_default_when_creating(db):
    """파티션이 늦게 만들어져 행이 DEFAULT에 들어가 있어도 생성이 실패하지 않는다."""
    db.execute(f"DROP TABLE {name(TODAY)}")
    add_event(db, "today", TODAY + timedelta(hours=1))
    add_event(db, "skewed", TODAY + timedelta(days=3650))
    assert location(db, "today") == "post_events_default"

    db.execute("SELECT * FROM maintain_partitions(3)")

    assert location(db, "today") == name(TODAY)
    assert location(db, "skewed") == "post_events_default"


def test_rejects_retention_below_one_day(db):
    with pytest.raises(psycopg.errors.RaiseException):
        db.execute("SELECT * FROM maintain_partitions(0)")


def test_deletes_default_rows_by_insert_time(db):
    """rev_time이 1970년인 행은 저장한 지 3일이 지나야 지운다. 롤업은 남는다."""
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    add_event(db, "expired", epoch)
    add_event(db, "kept", epoch)
    boundary = TODAY - timedelta(days=3)
    set_inserted_at = "UPDATE post_events_default SET inserted_at = %s WHERE rev = %s"
    db.execute(set_inserted_at, (boundary - timedelta(seconds=1), "expired"))
    db.execute(set_inserted_at, (boundary, "kept"))
    db.execute("INSERT INTO post_counts_minute VALUES (%s, 'delete', 2)", (epoch,))

    rows = db.execute("SELECT * FROM maintain_partitions(3)").fetchall()

    assert ("delete", "post_events_default") in rows
    assert db.execute("SELECT rev FROM post_events").fetchall() == [("kept",)]
    assert db.execute("SELECT sum(events) FROM post_counts_minute").fetchone()[0] == 2
    assert db.execute("SELECT * FROM maintain_partitions(3)").fetchall() == []


def test_does_not_deadlock_with_consumer(db, db_url):
    """consumer가 부모 → 파티션 순서로 잠그는 도중에 관리 작업이 와도 둘 다 끝난다."""
    add_partition(db, TODAY - timedelta(days=4))  # 지울 파티션
    db.execute(f"DROP TABLE {name(TODAY + timedelta(days=3))}")  # 만들 파티션

    def maintain():
        with psycopg.connect(db_url, autocommit=True) as conn:
            return conn.execute("SELECT * FROM maintain_partitions(3)").fetchall()

    with psycopg.connect(db_url) as consumer, ThreadPoolExecutor(1) as pool:
        add_event(consumer, "today", TODAY)
        job = pool.submit(maintain)
        # 관리 작업이 consumer의 잠금을 기다릴 때까지 기다린다. 그래야 순서가 매번 같다.
        waiting = "SELECT count(*) FROM pg_locks WHERE NOT granted"
        while db.execute(waiting).fetchone()[0] == 0:
            time.sleep(0.01)
        add_event(consumer, "epoch", datetime(1970, 1, 1, tzinfo=UTC))
        consumer.commit()
        actions = {action for action, _ in job.result(timeout=10)}

    assert actions == {"create", "drop"}
