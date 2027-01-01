"""그림자 기록기: 파이프라인과 따로 같은 스트림을 받아 두고, 장애 뒤 DB와 한 건씩 비교한다.

chaos/inject.sh가 파드로 띄운다. 파이프라인이 남긴 값(커서, offset, Kafka)만 보면
파이프라인이 처음부터 못 받은 이벤트는 알 수 없다. 그래서 비교 기준을 Jetstream에서 직접 받는다.

1) 멈추라고 할 때까지 이벤트의 seq와 키를 파일에 적는다.
2) 파이프라인이 마지막 seq까지 저장하면 DB와 비교한다. 결과는 JSON 한 줄이다.
   유실이 있거나, 롤업이 틀리거나, 기록기 자신이 빠뜨린 것이 있으면 1로 끝난다.
"""

import asyncio
import base64
import json
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlencode

import psycopg
import websockets
from confluent_kafka import Consumer, TopicPartition

from chaos.probe import (
    CHECK_BATCH,
    DATABASE_URL,
    KAFKA_CONFIG,
    KAFKA_TIMEOUT_S,
    STOP_FILE,
    TOPIC,
    db_offsets,
    missing_keys,
    rollup_difference,
    wait_until_stored,
)
from common.limits import WS_MAX_MESSAGE_BYTES
from producer.config import COLLECTIONS, DLQ_TOPIC, JETSTREAM_URL, SOURCE
from producer.envelope import time_to_us

RECORD_FILE = Path("/tmp/shadow.jsonl")
STOP_CHECK_S = 1.0
RECONNECT_WAIT_S = 1.0
INGEST_TIMEOUT_S = 1800.0  # 2시간 차단 뒤에는 producer가 초당 500건씩 밀린 것을 받는다


def parse(message: str | bytes) -> tuple[int, tuple] | None:
    """원본에서 (seq, probe.event_key와 같은 모양의 키)를 꺼낸다. 저장 대상이 아니면 None.

    producer의 build_envelope를 쓰지 않는다. 같은 코드를 쓰면 그 코드의 버그를 둘 다 겪어서
    유실이 보이지 않는다. 형식이 예상과 다르면 여기서 예외로 멈춘다.
    """
    payload = json.loads(message)["payload"]
    kind = payload["$type"].rsplit("#", 1)[-1]
    if kind == "info":
        raise RuntimeError(f"기록기가 이벤트를 놓쳤을 수 있다: {payload}")
    if kind == "commit":
        uri = f"at://{payload['did']}/{payload['collection']}/{payload['rkey']}"
        return payload["seq"], ("post", uri, payload["rev"])
    if kind in ("account", "identity"):
        return payload["seq"], ("account", payload["did"], time_to_us(payload["time"]))
    return None


async def record(url: str, path: Path) -> int:
    """STOP_FILE이 생길 때까지 받아 적고, 다시 붙은 횟수를 돌려준다."""
    last_seq, connections = None, 0
    with path.open("w") as out:
        while not STOP_FILE.exists():
            params = [("collections", c) for c in COLLECTIONS]
            if last_seq is not None:
                # 기록기도 끊길 수 있다. 마지막 seq부터 이어 받아야 기준에 구멍이 없다.
                params.append(("cursor", str(last_seq)))
            try:
                async with websockets.connect(
                    f"{url}?{urlencode(params)}",
                    subprotocols=["xrpc.v1.json"],
                    max_size=WS_MAX_MESSAGE_BYTES,
                ) as ws:
                    connections += 1
                    while not STOP_FILE.exists():
                        try:
                            message = await asyncio.wait_for(ws.recv(), STOP_CHECK_S)
                        except TimeoutError:
                            continue
                        event = parse(message)
                        if event is None:
                            continue
                        if last_seq is None:
                            print("shadow_ready", flush=True)
                        last_seq, key = event
                        out.write(json.dumps([last_seq, *key]) + "\n")
            except (OSError, websockets.exceptions.WebSocketException) as exc:
                print(f"shadow_disconnected {exc!r}", flush=True)
                await asyncio.sleep(RECONNECT_WAIT_S)
    return connections - 1


def load(path: Path) -> dict[int, tuple]:
    """파일 → {seq: 키}. 다시 붙을 때 겹쳐 받은 이벤트는 seq가 같아 하나로 합쳐진다."""
    with path.open() as lines:
        return {seq: tuple(key) for seq, *key in map(json.loads, lines)}


def wait_until_ingested(conn: psycopg.Connection, last_seq: int) -> None:
    """producer의 안전한 커서가 last_seq를 넘을 때까지 기다린다. 그때까지는 모두 Kafka에 있다."""
    deadline = time.monotonic() + INGEST_TIMEOUT_S
    sql = "SELECT cursor_seq FROM ingest_cursor WHERE source = %s"
    while (cursor := conn.execute(sql, [SOURCE]).fetchone()[0]) < last_seq:
        if time.monotonic() > deadline:
            raise TimeoutError(f"producer가 따라잡지 못함: 커서 {cursor}, 목표 {last_seq}")
        time.sleep(1)


def read_kafka(kafka: Consumer, topic: str, partition: int, start: int, end: int):
    """[start, end) 구간의 메시지 값을 차례로 낸다."""
    position = start
    kafka.assign([TopicPartition(topic, partition, start)])
    while position < end:
        message = kafka.poll(KAFKA_TIMEOUT_S)
        if message is None or message.error():
            raise RuntimeError(f"Kafka를 읽지 못함: {topic}[{partition}] offset {position}")
        if message.offset() >= end:
            return
        position = message.offset() + 1
        yield json.loads(message.value())


def dlq_seqs(kafka: Consumer) -> set[int]:
    """DLQ에 있는 이벤트의 seq. DLQ에 남은 것은 버려진 것이 아니므로 유실로 세지 않는다."""
    start, end = kafka.get_watermark_offsets(TopicPartition(DLQ_TOPIC, 0), timeout=KAFKA_TIMEOUT_S)
    seqs = set()
    for item in read_kafka(kafka, DLQ_TOPIC, 0, start, end):
        if item.get("stage") == "consumer":
            item = json.loads(base64.b64decode(item["original_base64"]))
        seqs.add(item.get("source_seq"))
    return seqs


def compare_with_db(conn: psycopg.Connection, shadow: dict[int, tuple], since: datetime) -> dict:
    """기록기의 이벤트와 DB를 비교한다. missing_seqs는 DB에 없는 이벤트의 seq다."""
    items = list(shadow.items())
    missing = []
    for i in range(0, len(items), CHECK_BATCH):
        batch = items[i : i + CHECK_BATCH]
        absent = set(missing_keys(conn, [key for _, key in batch]))
        missing += [seq for seq, key in batch if key in absent]
    # 반대 방향: 파이프라인에는 있는데 기록기에 없으면 기준이 잘못된 것이라 결과를 믿을 수 없다.
    # rev_time 조건은 최근 파티션만 읽기 위해서다. 시각이 틀린 rev(1970년 등)는 이 방향에서 빠진다.
    stored = conn.execute(
        """
        SELECT source_seq, extract(epoch FROM inserted_at)::float8, source_time_us / 1e6::float8
        FROM post_events
        WHERE rev_time >= %s AND source_seq BETWEEN %s AND %s
        ORDER BY inserted_at
        """,
        [since, min(shadow), max(shadow)],
    ).fetchall()
    inserted = [row[1] for row in stored]
    return {
        "missing_seqs": missing,
        "not_in_shadow": sum(seq not in shadow for seq, _, _ in stored),
        "longest_store_gap_s": round(
            max((b - a for a, b in zip(inserted, inserted[1:], strict=False)), default=0), 1
        ),
        "max_delay_s": round(max((at - event for _, at, event in stored), default=0), 1),
        "rollup_minutes_wrong": rollup_difference(conn, since),
    }


def removed_later(shadow: dict[int, tuple], lost: list[int]) -> int:
    """lost 중 그 뒤에 같은 글이 고쳐지거나 지워졌거나, 그 계정에 이벤트가 있었던 것의 수.

    Jetstream은 되감을 때 이미 없어진 글의 옛 이벤트를 빼고 보낸다. 그래서 빠진 것인지 구분한다.
    유실에서 빼지는 않는다.
    """
    last_seq: dict[str, int] = {}
    for seq, (_, subject, _) in shadow.items():
        last_seq[subject] = max(seq, last_seq.get(subject, seq))
    count = 0
    for seq in lost:
        subject = shadow[seq][1]
        did = subject.removeprefix("at://").split("/")[0]
        count += max(last_seq[subject], last_seq.get(did, seq)) > seq
    return count


def gap_count(conn: psycopg.Connection) -> int:
    return conn.execute("SELECT count(*) FROM ingest_gaps").fetchone()[0]


def main() -> int:
    since = datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(minutes=1)
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        starts, gaps_before = db_offsets(conn), gap_count(conn)

    reconnects = asyncio.run(record(JETSTREAM_URL, RECORD_FILE))
    shadow = load(RECORD_FILE)

    kafka = Consumer(KAFKA_CONFIG | {"group.id": "chaos-shadow"})
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        wait_until_ingested(conn, max(shadow))
        ends = {
            p: kafka.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=KAFKA_TIMEOUT_S)[1]
            for p in starts
        }
        wait_until_stored(conn, ends)
        result = compare_with_db(conn, shadow, since)
        new_gaps = gap_count(conn) - gaps_before
    in_kafka = [
        event["source_seq"]
        for p, start in starts.items()
        for event in read_kafka(kafka, TOPIC, p, start, ends[p])
    ]
    missing = result.pop("missing_seqs")
    in_dlq = dlq_seqs(kafka).intersection(missing) if missing else set()
    kafka.close()

    lost = [seq for seq in missing if seq not in in_dlq]
    report = {
        "shadow_events": len(shadow),
        "shadow_reconnects": reconnects,
        "lost": len(lost),
        "lost_removed_later": removed_later(shadow, lost),
        "lost_sample": [[seq, *shadow[seq]] for seq in lost[:5]],
        "in_dlq": len(in_dlq),
        "kafka_events": len(in_kafka),
        # Kafka에 두 번 들어간 이벤트. 0보다 커도 정상이다. DB가 걸러 냈는지는 롤업으로 본다.
        "kafka_redelivered": len(in_kafka) - len(set(in_kafka)),
        **result,
        "new_ingest_gaps": new_gaps,
    }
    print("shadow_report " + json.dumps(report), flush=True)
    healthy = not (lost or report["not_in_shadow"] or report["rollup_minutes_wrong"] or new_gaps)
    return 0 if healthy else 1


if __name__ == "__main__":
    sys.exit(main())
