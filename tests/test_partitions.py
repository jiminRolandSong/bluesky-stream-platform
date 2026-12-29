"""파티션 자동 관리 시험 (ADR-009, db/migrations/006_hourly_partitions.sql)."""

import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import psycopg
import pytest

HOUR = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
TODAY = HOUR.replace(hour=0)
ONE_HOUR, ONE_DAY = timedelta(hours=1), timedelta(days=1)
DATED = "^post_events_[0-9]+$"


@pytest.fixture(autouse=True)
def only_undated_partitions(db):
    """날짜 파티션이 없는 상태에서 시작하고, 끝나면 다른 테스트가 쓸 파티션을 다시 만든다."""
    drop_dated(db)
    yield
    drop_dated(db)
    db.execute("SELECT ensure_partitions()")


def dated(db) -> list[str]:
    query = (
        "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid"
        " WHERE i.inhparent = 'post_events'::regclass AND c.relname ~ %s ORDER BY 1"
    )
    return [row[0] for row in db.execute(query, (DATED,)).fetchall()]


def drop_dated(db) -> None:
    for partition in dated(db):
        db.execute(f"DROP TABLE {partition}")


def name(start: datetime, size: timedelta = ONE_HOUR) -> str:
    return f"post_events_{start:%Y%m%d}" if size == ONE_DAY else f"post_events_{start:%Y%m%d%H}"


def add_partition(db, start: datetime, size: timedelta = ONE_HOUR) -> None:
    # 파티션 경계는 DDL이라 바인드 파라미터를 못 쓴다. 값은 테스트가 만든 날짜뿐이다.
    db.execute(
        f"CREATE TABLE {name(start, size)} PARTITION OF post_events "
        f"FOR VALUES FROM ('{start.isoformat()}') TO ('{(start + size).isoformat()}')"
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


def test_creates_hourly_partitions_one_day_ahead(db):
    created = [row[0] for row in db.execute("SELECT ensure_partitions()").fetchall()]

    assert created == [name(HOUR + i * ONE_HOUR) for i in range(25)]
    assert db.execute("SELECT ensure_partitions()").fetchall() == []


def test_keeps_daily_partitions_made_before(db):
    """하루 파티션이 덮는 시간에는 1시간 파티션을 만들지 않는다. 범위가 겹치면 생성이 실패한다."""
    add_partition(db, TODAY, ONE_DAY)

    db.execute("SELECT ensure_partitions()")

    first_hour = TODAY + ONE_DAY
    hours = int((HOUR + 24 * ONE_HOUR - first_hour) / ONE_HOUR) + 1
    expected = [name(first_hour + i * ONE_HOUR) for i in range(hours)]
    assert dated(db) == [name(TODAY, ONE_DAY), *expected]


def test_drops_only_partitions_past_retention(db):
    # 1시간 파티션: 끝나는 시각이 정확히 3일 전이면 지우고, 그다음 시간은 남긴다.
    expired, kept = HOUR - timedelta(days=3, hours=1), HOUR - timedelta(days=3)
    # 하루 파티션: 안에 3일이 안 지난 시간이 있으면 통째로 남긴다.
    expired_day = TODAY - timedelta(days=5)
    add_partition(db, expired)
    add_partition(db, kept)
    add_partition(db, expired_day, ONE_DAY)
    db.execute("INSERT INTO post_counts_minute VALUES (%s, 'create', 5)", (expired,))

    rows = db.execute("SELECT * FROM maintain_partitions(3)").fetchall()

    dropped = {partition for action, partition in rows if action == "drop"}
    assert dropped == {name(expired), name(expired_day, ONE_DAY)}
    assert name(kept) in dated(db) and name(HOUR) in dated(db)
    # 롤업은 영구 보존이다.
    assert db.execute("SELECT sum(events) FROM post_counts_minute").fetchone()[0] == 5
    # 다시 불러도 할 일이 없다(멱등).
    assert db.execute("SELECT * FROM maintain_partitions(3)").fetchall() == []


def test_keeps_daily_partition_with_recent_hours(db):
    """끝나는 시각이 아직 3일이 안 지난 하루 파티션은 앞부분이 오래됐어도 지우지 않는다."""
    add_partition(db, TODAY - timedelta(days=3), ONE_DAY)

    db.execute("SELECT * FROM maintain_partitions(3)")

    assert name(TODAY - timedelta(days=3), ONE_DAY) in dated(db)


def test_moves_rows_out_of_default_when_creating(db):
    """파티션이 늦게 만들어져 행이 DEFAULT에 들어가 있어도 생성이 실패하지 않는다."""
    add_event(db, "now", HOUR)
    add_event(db, "skewed", HOUR + timedelta(days=3650))
    assert location(db, "now") == "post_events_default"

    db.execute("SELECT * FROM maintain_partitions(3)")

    assert location(db, "now") == name(HOUR)
    assert location(db, "skewed") == "post_events_default"


def test_rejects_retention_below_one_day(db):
    with pytest.raises(psycopg.errors.RaiseException):
        db.execute("SELECT * FROM maintain_partitions(0)")


@pytest.mark.parametrize(
    ("rev_time", "partition"),
    [
        (datetime(1970, 1, 1, tzinfo=UTC), "post_events_early"),
        (HOUR + timedelta(days=3650), "post_events_default"),
    ],
)
def test_deletes_untrusted_rows_by_insert_time(db, rev_time, partition):
    """rev_time을 믿을 수 없는 행은 저장한 지 3일이 지나야 지운다. 롤업은 남는다."""
    add_event(db, "expired", rev_time)
    add_event(db, "kept", rev_time)
    assert location(db, "kept") == partition
    boundary = HOUR - timedelta(days=3)
    set_inserted_at = "UPDATE post_events SET inserted_at = %s WHERE rev = %s"
    db.execute(set_inserted_at, (boundary - timedelta(seconds=1), "expired"))
    db.execute(set_inserted_at, (boundary, "kept"))
    db.execute("INSERT INTO post_counts_minute VALUES (%s, 'delete', 2)", (rev_time,))

    rows = db.execute("SELECT * FROM maintain_partitions(3)").fetchall()

    assert ("delete", partition) in rows
    assert db.execute("SELECT rev FROM post_events").fetchall() == [("kept",)]
    assert db.execute("SELECT sum(events) FROM post_counts_minute").fetchone()[0] == 2
    assert db.execute("SELECT * FROM maintain_partitions(3)").fetchall() == []


def test_does_not_deadlock_with_consumer(db, db_url):
    """consumer가 부모 → 파티션 순서로 잠그는 도중에 관리 작업이 와도 둘 다 끝난다."""
    add_partition(db, HOUR - timedelta(days=4))  # 지울 파티션
    add_partition(db, HOUR)  # consumer가 쓰는 파티션. 나머지 시간은 관리 작업이 만든다.

    def maintain():
        with psycopg.connect(db_url, autocommit=True) as conn:
            return conn.execute("SELECT * FROM maintain_partitions(3)").fetchall()

    with psycopg.connect(db_url) as consumer, ThreadPoolExecutor(1) as pool:
        add_event(consumer, "now", HOUR)
        job = pool.submit(maintain)
        # 관리 작업이 consumer의 잠금을 기다릴 때까지 기다린다. 그래야 순서가 매번 같다.
        waiting = "SELECT count(*) FROM pg_locks WHERE NOT granted"
        while db.execute(waiting).fetchone()[0] == 0:
            time.sleep(0.01)
        add_event(consumer, "skewed", HOUR + timedelta(days=3650))
        consumer.commit()
        actions = {action for action, _ in job.result(timeout=10)}

    assert actions == {"create", "drop"}
