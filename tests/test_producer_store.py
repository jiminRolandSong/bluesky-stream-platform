from producer import store


def test_cursor_round_trip_and_update(db):
    assert store.load_cursor(db, "us-east") is None
    store.save_cursor(db, "us-east", 100)
    store.save_cursor(db, "us-east", 150)
    assert store.load_cursor(db, "us-east") == 150
    assert store.load_cursor(db, "us-west") is None  # 엔드포인트별로 따로 (ADR-003)


def test_gap_is_recorded(db):
    store.record_gap(db, "us-east", 500, 9000)
    row = db.execute("SELECT source, last_cursor, new_floor FROM ingest_gaps").fetchone()
    assert row == ("us-east", 500, 9000)
