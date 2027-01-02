"""consumer 배치 트랜잭션 시험 (ADR-007, ADR-008).

실제 PostgreSQL에 db/migrations/를 적용해 돈다.
"""

import base64
import json
import random
from datetime import UTC, datetime, timedelta

import pytest

from consumer.batch import Record, process_batch
from consumer.tid import ALPHABET

TOPIC = "jetstream.events"


def tid(moment: datetime, clock_id: int = 0) -> str:
    micros = (moment - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)
    value = (micros << 10) | clock_id
    chars = []
    for _ in range(13):
        chars.append(ALPHABET[value % 32])
        value //= 32
    return "".join(reversed(chars))


NOW = datetime.now(UTC).replace(second=30, microsecond=0)


def post(rkey: str, operation: str = "create", clock_id: int = 0, **extra) -> dict:
    envelope = {
        "kind": "commit",
        "did": "did:plc:abc",
        "collection": "app.bsky.feed.post",
        "rkey": rkey,
        "operation": operation,
        "uri": f"at://did:plc:abc/app.bsky.feed.post/{rkey}",
        "rev": tid(NOW, clock_id),
        "cid": None if operation == "delete" else "bafy",
        "record": None if operation == "delete" else {"text": "hi", "langs": ["ko"]},
        "source_seq": 1,
        "source_time_us": 1,
        "received_at": NOW.isoformat(),
        "schema_version": 1,
    }
    return envelope | extra


def records(*envelopes, partition=0, start=0) -> list[Record]:
    return [
        Record(TOPIC, partition, start + i, json.dumps(e).encode()) for i, e in enumerate(envelopes)
    ]


class DlqSink:
    def __init__(self, fail=False):
        self.sent = []
        self.fail = fail

    def __call__(self, dead_letters):
        if self.fail:
            raise RuntimeError("DLQ 전송 실패")
        self.sent.extend(dead_letters)


def snapshot(db):
    """비교용: 이벤트 수, 롤업, offset."""
    return (
        db.execute("SELECT count(*) FROM post_events").fetchone()[0],
        db.execute(
            "SELECT minute, operation, events FROM post_counts_minute ORDER BY 1, 2"
        ).fetchall(),
        db.execute(
            "SELECT topic, partition, next_offset FROM consumer_offsets ORDER BY 1, 2"
        ).fetchall(),
    )


def test_same_batch_twice_gives_same_result(db):
    batch = records(post("a"), post("b"), post("a", operation="delete", clock_id=1))
    process_batch(db, batch, DlqSink())
    first = snapshot(db)
    process_batch(db, batch, DlqSink())
    assert snapshot(db) == first
    assert first[0] == 3
    assert first[2] == [(TOPIC, 0, 3)]


def test_rollup_counts_only_new_rows(db):
    process_batch(db, records(post("a"), post("b")), DlqSink())
    process_batch(db, records(post("b"), post("c"), start=2), DlqSink())  # b는 중복
    rollup = db.execute("SELECT operation, events FROM post_counts_minute").fetchall()
    assert rollup == [("create", 3)]


@pytest.mark.parametrize("seed", range(5))
def test_replays_in_any_batches_keep_rollup_exact(db, seed):
    """장애 뒤처럼 앞 위치에서, 다른 크기의 배치로 다시 읽어도 롤업은 한 번 처리한 것과 같다."""
    rng = random.Random(seed)
    moments = [NOW - timedelta(minutes=rng.randrange(3)) for _ in range(60)]
    events = records(
        *(
            post(f"r{i}", rng.choice(["create", "update", "delete"]), rev=tid(moment, i))
            for i, moment in enumerate(moments)
        )
    )
    process_batch(db, events, DlqSink())
    expected = db.execute("SELECT * FROM post_counts_minute ORDER BY 1, 2").fetchall()
    db.execute("TRUNCATE post_events, post_counts_minute, consumer_offsets")

    position = 0
    while position < len(events):
        batch = events[position : position + rng.randint(1, 20)]
        if rng.random() < 0.3:
            # 커밋 직전에 실패한 배치. 아무것도 남지 않아야 하고, 같은 위치에서 다시 읽는다.
            broken = Record(TOPIC, 0, batch[-1].offset + 1, b"not json")
            with pytest.raises(RuntimeError):
                process_batch(db, [*batch, broken], DlqSink(fail=True))
            continue
        process_batch(db, batch, DlqSink())
        position += len(batch)
        if rng.random() < 0.3:
            position = rng.randrange(position)  # 저장된 위치보다 앞에서 다시 시작
    # 운에 맡기지 않고, 마지막에 앞쪽부터 한 번은 꼭 다시 읽는다.
    process_batch(db, events[rng.randrange(30) :], DlqSink())

    assert db.execute("SELECT * FROM post_counts_minute ORDER BY 1, 2").fetchall() == expected
    # 롤업은 이벤트 로그를 직접 센 값과도 같다.
    counted = "SELECT date_trunc('minute', rev_time), operation, count(*) FROM post_events"
    assert db.execute(f"{counted} GROUP BY 1, 2 ORDER BY 1, 2").fetchall() == expected


def test_bad_message_goes_to_dlq_and_others_commit(db):
    batch = records(post("a"), post("bad", operation="move"), post("c"))
    batch.insert(1, Record(TOPIC, 0, 99, b"not json"))
    sink = DlqSink()
    process_batch(db, batch, sink)
    assert db.execute("SELECT count(*) FROM post_events").fetchone()[0] == 2
    assert [d["offset"] for d in sink.sent] == [99, 1]
    assert base64.b64decode(sink.sent[0]["original_base64"]) == b"not json"
    # 실패한 메시지 뒤까지 offset이 넘어간다: DLQ에 넣었으니 처리 완료다.
    assert db.execute("SELECT next_offset FROM consumer_offsets").fetchone()[0] == 3


def test_row_rejected_by_db_does_not_affect_rest_of_batch(db):
    process_batch(db, records(post("dup")), DlqSink())
    # \u0000은 JSON으로는 맞지만 PostgreSQL jsonb가 거절한다. 형식 오류와 달리 INSERT에서 터진다.
    rejected = post("nul", record={"text": "\u0000"})
    batch = records(post("a"), post("dup"), rejected, post("b", "delete"), start=1)
    sink = DlqSink()
    result = process_batch(db, batch, sink)
    assert result.outcomes == {"inserted": 2, "duplicate": 1, "dlq": 1}
    assert [item["offset"] for item in sink.sent] == [3]
    events, rollup, offsets = snapshot(db)
    assert events == 3
    assert {operation: count for _, operation, count in rollup} == {"create": 2, "delete": 1}
    assert offsets == [(TOPIC, 0, 5)]


def test_dlq_failure_rolls_back_everything(db):
    batch = records(post("a"), post("bad", operation="move"))
    with pytest.raises(RuntimeError):
        process_batch(db, batch, DlqSink(fail=True))
    # 데이터도 offset도 남지 않는다. 다시 읽으면 처음부터 처리한다.
    assert snapshot(db) == (0, [], [])


def test_offsets_are_saved_per_partition(db):
    process_batch(
        db,
        records(post("a"), partition=0, start=10) + records(post("b"), partition=2, start=5),
        DlqSink(),
    )
    assert snapshot(db)[2] == [(TOPIC, 0, 11), (TOPIC, 2, 6)]


def test_account_event_is_recorded_once(db):
    account = {
        "kind": "account",
        "did": "did:plc:abc",
        "record": {"identity": {"handle": "a.bsky.social"}},
        "source_seq": 5,
        "source_time_us": 123,
        "received_at": NOW.isoformat(),
        "schema_version": 1,
    }
    process_batch(db, records(account, account), DlqSink())
    rows = db.execute("SELECT kind, payload FROM account_events").fetchall()
    assert rows == [("identity", {"handle": "a.bsky.social"})]


def test_extracted_columns(db):
    record = {
        "text": "hi #bsky",
        "createdAt": "2026-12-20T00:00:00Z",
        "langs": ["ko", "en"],
        "facets": [{"features": [{"$type": "app.bsky.richtext.facet#tag", "tag": "bsky"}]}],
    }
    process_batch(db, records(post("a", record=record)), DlqSink())
    row = db.execute("SELECT created_at, langs, hashtags, rev_time FROM post_events").fetchone()
    assert row[0] == datetime(2026, 12, 20, tzinfo=UTC)
    assert row[1] == ["ko", "en"]
    assert row[2] == ["bsky"]
    assert row[3] == NOW


def gaps(db):
    return db.execute(
        "SELECT source, last_cursor, new_floor FROM ingest_gaps ORDER BY source"
    ).fetchall()


def test_messages_deleted_from_kafka_are_recorded_as_gap(db):
    process_batch(db, records(post("a")) + records(post("b"), partition=1), DlqSink())
    # 둘 다 다음 offset은 1인데 각각 5와 9부터 온다: 그 사이는 Kafka에서 지워졌다.
    batch = records(post("c"), start=5) + records(post("d"), partition=1, start=9)
    process_batch(db, batch, DlqSink())
    expected = [(f"kafka:{TOPIC}:0", 0, 5), (f"kafka:{TOPIC}:1", 0, 9)]
    assert gaps(db) == expected
    # 같은 배치를 다시 처리해도 구간이 또 생기지 않는다.
    process_batch(db, batch, DlqSink())
    assert gaps(db) == expected


def test_recreated_kafka_is_recorded_as_gap(db):
    process_batch(db, records(post("a"), start=500), DlqSink())
    batch = records(post("b"))  # 빈 Kafka라 offset이 0부터 다시 시작한다
    assert process_batch(db, batch, DlqSink()).lost_messages == 1
    assert gaps(db) == [(f"kafka:{TOPIC}:0", 500, 0)]
    process_batch(db, records(post("c"), start=1), DlqSink())  # 이어지는 배치는 정상이다
    assert len(gaps(db)) == 1


def test_no_gap_when_offsets_were_cleared_for_a_new_kafka(db):
    """복구 절차(db/recover-kafka-lost.sql)를 밟으면 다시 받으므로 유실로 남기지 않는다."""
    process_batch(db, records(post("a"), start=500), DlqSink())
    db.execute("DELETE FROM consumer_offsets")
    process_batch(db, records(post("b")), DlqSink())
    assert gaps(db) == []


def test_no_gap_on_first_start_or_continuous_offsets(db):
    process_batch(db, records(post("a"), start=100), DlqSink())  # 저장된 offset이 없다
    process_batch(db, records(post("b"), start=101), DlqSink())
    assert gaps(db) == []


def test_gap_is_rolled_back_with_failed_batch(db):
    process_batch(db, records(post("a")), DlqSink())
    batch = records(post("bad", operation="move"), start=5)
    with pytest.raises(RuntimeError):
        process_batch(db, batch, DlqSink(fail=True))
    assert gaps(db) == []
