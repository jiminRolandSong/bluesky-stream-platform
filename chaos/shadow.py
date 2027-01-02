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
import os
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
RESEND_FILE = Path("/tmp/resend.jsonl")
STOP_CHECK_S = 1.0
RECONNECT_WAIT_S = 1.0
# cursor-expired용. 0보다 크면 producer의 커서를 이만큼 전으로 돌리고, 기록기는 서버가 보관한
# 가장 오래된 이벤트부터 적는다.
START_HOURS_AGO = float(os.environ.get("START_HOURS_AGO", "0"))
# 1e15 이상의 커서는 유닉스 마이크로초로 읽힌다. 2001년이라 항상 보관된 첫 이벤트로 당겨진다.
# 한도를 넘긴 seq를 쓰면 HTTP 400(CursorTooOld)으로 거절된다.
OLDEST_CURSOR = 10**15
# kafka-lost용. Kafka를 새로 만들어 offset이 0부터 다시 시작한다.
KAFKA_LOST = bool(os.environ.get("KAFKA_LOST"))
# 36시간 밀린 것은 수백만 건이라 CI에서 다 받지 못한다. 되감기 시작점부터 이만큼만 비교한다.
OLD_START_MAX_EVENTS = 50_000
INGEST_TIMEOUT_S = 5400.0  # 2시간에 150만 건이 몰린 날, 초당 500건으로 약 47분이 걸린다


def parse(message: str | bytes) -> tuple[int, tuple] | None:
    """원본에서 (seq, probe.event_key와 같은 모양의 키)를 꺼낸다. 저장 대상이 아니면 None.

    producer의 build_envelope를 쓰지 않는다. 같은 코드를 쓰면 그 코드의 버그를 둘 다 겪어서
    유실이 보이지 않는다. 형식이 예상과 다르면 여기서 예외로 멈춘다.
    """
    payload = json.loads(message)["payload"]
    kind = payload["$type"].rsplit("#", 1)[-1]
    if kind == "info":
        if START_HOURS_AGO and payload.get("name") == "OutdatedCursor":
            return None  # 일부러 오래된 커서를 썼다. 기록은 서버가 주는 첫 이벤트부터 한다
        raise RuntimeError(f"기록기가 이벤트를 놓쳤을 수 있다: {payload}")
    if kind == "commit":
        uri = f"at://{payload['did']}/{payload['collection']}/{payload['rkey']}"
        return payload["seq"], ("post", uri, payload["rev"])
    if kind in ("account", "identity"):
        return payload["seq"], ("account", payload["did"], time_to_us(payload["time"]))
    return None


async def seq_at(url: str, hours_ago: float) -> int:
    """그 시각 첫 이벤트의 seq. v2 커서에는 seq 대신 유닉스 마이크로초도 넣을 수 있다."""
    params = [("collections", c) for c in COLLECTIONS]
    params.append(("cursor", str(round((time.time() - hours_ago * 3600) * 1e6))))
    async with websockets.connect(
        f"{url}?{urlencode(params)}",
        subprotocols=["xrpc.v1.json"],
        max_size=WS_MAX_MESSAGE_BYTES,
    ) as ws:
        async for message in ws:
            if event := parse(message):
                return event[0]
    raise RuntimeError(f"{hours_ago}시간 전 이벤트를 받지 못함")


async def expired_cursor(url: str) -> int:
    """START_HOURS_AGO 전의 seq를 어림한다. 되감기 한도 밖이라 서버에 물어볼 수 없다.

    한도 안의 두 시각에서 잰 증가 속도로 그보다 앞을 계산한다.
    """
    newer, older = await seq_at(url, 33), await seq_at(url, 35)
    return older - round((newer - older) / 2 * (START_HOURS_AGO - 35))


async def record(
    url: str,
    path: Path,
    start_cursor: int | None = None,
    max_events: int | None = None,
    until_seq: int | None = None,
) -> int:
    """STOP_FILE이 생기거나 max_events건 또는 until_seq까지 받아 적고, 다시 붙은 횟수를 돌려준다."""
    last_seq, connections, written = start_cursor, 0, 0

    def done() -> bool:
        return (
            STOP_FILE.exists()
            or (max_events is not None and written >= max_events)
            or (until_seq is not None and written > 0 and last_seq >= until_seq)
        )

    with path.open("w") as out:
        while not done():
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
                    while not done():
                        try:
                            message = await asyncio.wait_for(ws.recv(), STOP_CHECK_S)
                        except TimeoutError:
                            continue
                        event = parse(message)
                        if event is None:
                            continue
                        if written == 0:
                            print("shadow_ready", flush=True)
                        last_seq, key = event
                        out.write(json.dumps([last_seq, *key]) + "\n")
                        written += 1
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


def removed_later(shadow: dict[int, tuple], missing: set[int]) -> set[int]:
    """missing 중 그 뒤에 같은 글이 고쳐지거나 지워졌거나, 그 계정에 이벤트가 있었던 것."""
    last_seq: dict[str, int] = {}
    for seq, (_, subject, _) in shadow.items():
        last_seq[subject] = max(seq, last_seq.get(subject, seq))
    removed = set()
    for seq in missing:
        subject = shadow[seq][1]
        did = subject.removeprefix("at://").split("/")[0]
        if max(last_seq[subject], last_seq.get(did, seq)) > seq:
            removed.add(seq)
    return removed


def withheld_by_server(url: str, shadow: dict[int, tuple], missing: set[int]) -> set[int]:
    """missing 중 Jetstream에 다시 요청해도 오지 않는 것 (ADR-017).

    Jetstream은 되감을 때 이미 없어진 글의 옛 이벤트를 빼고 보낸다. 파이프라인이 놓친 것과
    구분하려고 기록기가 같은 구간을 직접 다시 받아 본다. 글이 그대로인데 안 오는 것은 설명되지
    않으므로 유실로 남긴다.
    """
    STOP_FILE.unlink()  # record()가 바로 끝나지 않게 한다
    asyncio.run(record(url, RESEND_FILE, min(missing), until_seq=max(missing)))
    return removed_later(shadow, missing - load(RESEND_FILE).keys())


def gap_count(conn: psycopg.Connection) -> int:
    return conn.execute("SELECT count(*) FROM ingest_gaps").fetchone()[0]


def main() -> int:
    since = datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(minutes=1)
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        starts, gaps_before = db_offsets(conn), gap_count(conn)

    if START_HOURS_AGO:
        since -= timedelta(hours=START_HOURS_AGO)
        cursor = asyncio.run(expired_cursor(JETSTREAM_URL))
        print(f"shadow_old_cursor {cursor}", flush=True)
        reconnects = asyncio.run(
            record(JETSTREAM_URL, RECORD_FILE, OLDEST_CURSOR, OLD_START_MAX_EVENTS)
        )
        # inject.sh가 producer의 커서를 바꾸고 다시 켤 때까지 기다린다.
        while not STOP_FILE.exists():
            time.sleep(STOP_CHECK_S)
    else:
        reconnects = asyncio.run(record(JETSTREAM_URL, RECORD_FILE))
    shadow = load(RECORD_FILE)
    if KAFKA_LOST:
        starts = dict.fromkeys(starts, 0)

    kafka = Consumer(KAFKA_CONFIG | {"group.id": "chaos-shadow"})
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        if START_HOURS_AGO:
            # 한도는 계속 앞으로 움직인다. 기록기보다 늦게 붙은 producer의 새 하한이 조금 더 뒤다.
            # 그 앞은 ingest_gaps에 남은 구간이라 비교하지 않는다.
            sql = "SELECT max(new_floor) FROM ingest_gaps WHERE last_cursor = %s"
            floor = conn.execute(sql, [cursor]).fetchone()[0]
            shadow = {seq: key for seq, key in shadow.items() if seq >= floor}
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
    missing = set(result.pop("missing_seqs"))
    in_dlq = dlq_seqs(kafka).intersection(missing) if missing else set()
    kafka.close()

    missing -= in_dlq
    withheld = withheld_by_server(JETSTREAM_URL, shadow, missing) if missing else set()
    lost = sorted(missing - withheld)
    report = {
        "shadow_events": len(shadow),
        "shadow_reconnects": reconnects,
        "lost": len(lost),
        # 서버가 다시 보내지 않은 이벤트. 유실과 따로 세고 결과 문서에 함께 적는다 (ADR-017).
        "withheld_by_server": len(withheld),
        "lost_sample": [[seq, *shadow[seq]] for seq in lost[:5]],
        "in_dlq": len(in_dlq),
        "kafka_events": len(in_kafka),
        # Kafka에 두 번 들어간 이벤트. 0보다 커도 정상이다. DB가 걸러 냈는지는 롤업으로 본다.
        "kafka_redelivered": len(in_kafka) - len(set(in_kafka)),
        **result,
        "new_ingest_gaps": new_gaps,
    }
    print("shadow_report " + json.dumps(report), flush=True)
    # 한도를 넘긴 끊김은 정확히 한 줄 남아야 한다. 안 남으면 유실을 숨긴 것이다 (CLAUDE.md §4-5).
    gaps_wrong = new_gaps != (1 if START_HOURS_AGO else 0)
    healthy = not (lost or report["not_in_shadow"] or report["rollup_minutes_wrong"] or gaps_wrong)
    return 0 if healthy else 1


if __name__ == "__main__":
    sys.exit(main())
