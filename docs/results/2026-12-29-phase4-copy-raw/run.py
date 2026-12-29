"""consumer의 저장 방식 비교: 지금의 executemany와 COPY + staging 테이블.

저장소 루트에서, 빈 DB에 db/migrations/를 적용한 뒤 돌린다.
  DATABASE_URL=postgresql://postgres:test@localhost:5432/copytest \
    PYTHONPATH=. python docs/results/2026-12-29-phase4-copy-raw/run.py
"""

import hashlib
import json
import os
import statistics
import time
from datetime import UTC, datetime, timedelta

import psycopg

from consumer.batch import Record, insert_together, post_params
from consumer.tid import ALPHABET

ROWS = 30_000
BATCH_SIZES = (100, 500, 2000, 5000)
COLUMNS = (
    "uri, rev, rev_time, did, rkey, operation, cid, record, created_at, langs, hashtags,"
    " source_seq, source_time_us, received_at"
)
# 롤업은 새로 들어간 행만 세므로(ADR-008) COPY도 staging을 거쳐 ON CONFLICT와 RETURNING을 써야 한다.
STAGING = f"CREATE TEMP TABLE staging ON COMMIT DELETE ROWS AS SELECT {COLUMNS} FROM post_events"
MERGE = (
    f"INSERT INTO post_events ({COLUMNS}) SELECT {COLUMNS} FROM staging"
    " ON CONFLICT DO NOTHING RETURNING uri, rev, date_trunc('minute', rev_time), operation"
)


def tid(moment: datetime) -> str:
    value = ((moment - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)) << 10
    chars = []
    for _ in range(13):
        chars.append(ALPHABET[value % 32])
        value //= 32
    return "".join(reversed(chars))


def make_records() -> list[Record]:
    """게시물 하나가 약 1KB가 되게 만든다."""
    start = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    records = []
    for i in range(ROWS):
        did = "did:plc:" + hashlib.md5(str(i * i % 9973).encode()).hexdigest()[:24]
        rkey = tid(start + timedelta(milliseconds=i))
        text = "".join(hashlib.md5(f"{i}-{part}".encode()).hexdigest() for part in range(14))
        envelope = {
            "kind": "commit",
            "did": did,
            "collection": "app.bsky.feed.post",
            "rkey": rkey,
            "operation": "create",
            "uri": f"at://{did}/app.bsky.feed.post/{rkey}",
            "rev": rkey,
            "cid": "bafyrei" + hashlib.sha256(str(i).encode()).hexdigest()[:52],
            "record": {"text": text, "langs": ["en"], "createdAt": start.isoformat()},
            "source_seq": i,
            "source_time_us": i,
            "received_at": start.isoformat(),
            "schema_version": 1,
        }
        records.append(Record("jetstream.events", 0, i, json.dumps(envelope).encode()))
    return records


def with_executemany(conn, batch):
    return sum(inserted is not None for _, _, inserted in insert_together(conn, batch))


def with_copy(conn, batch):
    rows = [post_params(json.loads(record.value)) for record in batch]
    names = COLUMNS.split(", ")
    with conn.cursor() as cur:
        with cur.copy(f"COPY staging ({COLUMNS}) FROM STDIN") as copy:
            for row in rows:
                copy.write_row([row[name.strip()] for name in names])
        return len(cur.execute(MERGE).fetchall())


def run(conn, method, records, size):
    """초당 저장한 행 수와, 배치 하나에 걸린 시간의 가운데 값(ms)."""
    times = []
    for start in range(0, len(records), size):
        began = time.perf_counter()
        with conn.transaction():
            method(conn, records[start : start + size])
        times.append(time.perf_counter() - began)
    return len(records) / sum(times), statistics.median(times) * 1000


def main():
    records = make_records()
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
        conn.execute(STAGING)
        print("배치\t방법\t회차\t행/초\t배치 ms")
        for size in BATCH_SIZES:
            for number in (1, 2, 3):
                for name, method in (("executemany", with_executemany), ("COPY", with_copy)):
                    conn.execute("TRUNCATE post_events")
                    conn.execute("CHECKPOINT")
                    speed, batch_ms = run(conn, method, records, size)
                    print(
                        size, name, number, f"{speed:.0f}", f"{batch_ms:.1f}", sep="\t", flush=True
                    )
        # 두 방법 모두 같은 배치를 다시 넣으면 0행이어야 한다(멱등).
        again = [method(conn, records[:500]) for method in (with_executemany, with_copy)]
        print("다시 넣었을 때 새 행", *again, sep="\t")


main()
