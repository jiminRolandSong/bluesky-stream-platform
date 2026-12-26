import asyncio

from producer import main, store
from producer.config import SOURCE
from producer.ingest import Ingestor
from tests.test_producer import FakeKafka


def test_cursor_round_trip_and_update(db, db_url):
    async def scenario():
        async with await store.connect(db_url) as conn:
            assert await store.load_cursor(conn, "us-east") is None
            await store.save_cursor(conn, "us-east", 100)
            await store.save_cursor(conn, "us-east", 150)
            assert await store.load_cursor(conn, "us-east") == 150
            assert await store.load_cursor(conn, "us-west") is None  # 엔드포인트별로 따로 (ADR-003)

    asyncio.run(scenario())


def test_gap_is_recorded(db, db_url):
    async def scenario():
        async with await store.connect(db_url) as conn:
            await store.record_gap(conn, "us-east", 500, 9000)

    asyncio.run(scenario())
    row = db.execute("SELECT source, last_cursor, new_floor FROM ingest_gaps").fetchone()
    assert row == ("us-east", 500, 9000)


def test_blocked_db_does_not_stop_the_loop_and_cursor_catches_up(db, db_url, monkeypatch):
    """DB가 연결은 유지한 채 답을 안 해도 다른 작업(수신)은 계속 돌고, 풀리면 다시 저장한다."""
    monkeypatch.setattr(main, "CURSOR_SAVE_TIMEOUT_S", 0.3)
    ingestor = Ingestor(FakeKafka(), start_cursor=100)
    saver = main.CursorSaver(db_url)
    ticks = 0

    async def receiving():
        nonlocal ticks
        while True:
            ticks += 1
            await asyncio.sleep(0.01)

    async def scenario():
        await saver.load()
        receiver = asyncio.create_task(receiving())
        with db.transaction():
            # 커서 저장이 이 잠금을 기다리며 멈춘다.
            db.execute("LOCK TABLE ingest_cursor IN ACCESS EXCLUSIVE MODE")
            await saver.save(ingestor)
        assert ticks > 10
        assert saver.last_saved is None
        await saver.save(ingestor)  # 새 연결로 다시 저장한다
        receiver.cancel()

    asyncio.run(scenario())
    row = db.execute("SELECT cursor_seq FROM ingest_cursor WHERE source = %s", (SOURCE,)).fetchone()
    assert row == (100,)
