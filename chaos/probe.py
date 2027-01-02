"""primary를 바꾸는 동안 DB와 파이프라인을 재는 탐침. chaos/failover.sh가 파드로 띄운다.

1) 0.2초마다 한 줄을 쓰고, DB가 "커밋했다"고 답한 번호를 기억한다.
   가장 긴 공백 = 쓰기 중단 시간(RTO). 답을 받았는데 끝난 뒤 없는 번호 = 비동기 복제의 유실(RPO).
2) 끝나면 그동안 Kafka를 지나간 이벤트가 모두 DB에 있는지, 롤업이 행 수와 같은지 본다.

결과는 JSON 한 줄이다. 파이프라인 이벤트가 빠졌거나 롤업이 틀리면 1로 끝난다.
"""

import asyncio
import json
import os
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, TopicPartition

DATABASE_URL = os.environ.get("DATABASE_URL", "")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka-0.kafka.bluesky.svc.cluster.local:9092")
TOPIC = "jetstream.events"
# 앱 consumer와 다른 그룹이고 offset을 저장하지 않는다. 운영 consumer의 위치에 영향을 주지 않는다.
KAFKA_CONFIG = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "chaos-probe",
    "enable.auto.commit": False,
}
STOP_FILE = Path("/tmp/stop")  # failover.sh가 이 파일을 만들면 쓰기를 끝내고 검사로 넘어간다

WRITE_INTERVAL_S = 0.2
CATCH_UP_TIMEOUT_S = 1800.0  # 2시간 차단 뒤에는 수십만 건이 밀린다
KAFKA_TIMEOUT_S = 30.0
CHECK_BATCH = 500
# 답이 없으면 2초 만에 포기하고 새로 붙는다. 길게 두면 DB가 아니라 탐침의 대기 시간을 재게 된다.
# 서버가 얼어붙으면 커널은 계속 ack를 보내서 TCP 시간 제한으로는 알 수 없다. 여기서 직접 잰다.
WRITE_TIMEOUT_S = 2.0


def longest_gap(times: list[float]) -> tuple[float, float]:
    """이웃한 두 시각 사이에서 가장 긴 공백의 (시작, 길이)."""
    gaps = [(b - a, a) for a, b in zip(times, times[1:], strict=False)]
    length, start = max(gaps)
    return start, length


async def write_until_stopped() -> tuple[dict[int, float], list[str]]:
    """멈추라고 할 때까지 쓴다. (커밋 답을 받은 번호 → 시각, 만난 오류 종류)를 돌려준다."""
    acked: dict[int, float] = {}
    errors: list[str] = []
    conn = None
    n = 0
    while not STOP_FILE.exists():
        # 실패한 번호는 다시 쓰지 않는다. 답만 못 받고 커밋됐을 수 있어 유실로도 세지 않는다.
        n += 1
        try:
            async with asyncio.timeout(WRITE_TIMEOUT_S):
                if conn is None:
                    conn = await psycopg.AsyncConnection.connect(DATABASE_URL, autocommit=True)
                await conn.execute("INSERT INTO chaos_probe (n) VALUES (%s)", [n])
            acked[n] = time.time()
        except (psycopg.Error, TimeoutError) as exc:
            if type(exc).__name__ not in errors:
                errors.append(type(exc).__name__)
            if conn is not None:
                await conn.close()
                conn = None
        await asyncio.sleep(WRITE_INTERVAL_S)
    if conn is not None:
        await conn.close()
    return acked, errors


def db_offsets(conn: psycopg.Connection) -> dict[int, int]:
    rows = conn.execute(
        "SELECT partition, next_offset FROM consumer_offsets WHERE topic = %s", [TOPIC]
    )
    return dict(rows.fetchall())


def wait_until_stored(conn: psycopg.Connection, ends: dict[int, int]) -> float:
    """consumer가 ends까지 저장할 때까지 기다리고, 걸린 시간을 돌려준다."""
    started = time.monotonic()
    while True:
        offsets = db_offsets(conn)
        if all(offsets.get(p, 0) >= end for p, end in ends.items()):
            return time.monotonic() - started
        if time.monotonic() - started > CATCH_UP_TIMEOUT_S:
            raise TimeoutError(f"consumer가 따라잡지 못함: DB {offsets}, 목표 {ends}")
        time.sleep(1)


def event_key(envelope: dict) -> tuple:
    if envelope["kind"] == "commit":
        return ("post", envelope["uri"], envelope["rev"])
    return ("account", envelope["did"], envelope["source_time_us"])


def missing_keys(conn: psycopg.Connection, keys: list[tuple]) -> list[tuple]:
    """keys 중 DB에 없는 것. 두 테이블 모두 기본 키 앞부분으로 찾으므로 큰 테이블에서도 빠르다."""
    missing = []
    for kind, sql in (
        ("post", "SELECT 1 FROM post_events WHERE uri = %s AND rev = %s"),
        ("account", "SELECT 1 FROM account_events WHERE did = %s AND source_time_us = %s"),
    ):
        wanted = [key for key in keys if key[0] == kind]
        if not wanted:
            continue
        with conn.cursor() as cur:
            cur.executemany(sql, [key[1:] for key in wanted], returning=True)
            found = [result.fetchone() is not None for result in cur.results()]
        missing += [key for key, ok in zip(wanted, found, strict=True) if not ok]
    return missing


def compare_kafka_with_db(
    conn: psycopg.Connection, kafka: Consumer, starts: dict[int, int], ends: dict[int, int]
) -> tuple[int, list[tuple]]:
    """[starts, ends) 구간의 Kafka 메시지를 다시 읽어 (확인한 수, DB에 없는 키)를 돌려준다."""
    checked, missing, keys = 0, [], []
    for partition, start in starts.items():
        position = start
        kafka.assign([TopicPartition(TOPIC, partition, start)])
        while position < ends[partition]:
            message = kafka.poll(KAFKA_TIMEOUT_S)
            if message is None or message.error():
                raise RuntimeError(f"Kafka를 읽지 못함: 파티션 {partition}, offset {position}")
            if message.offset() >= ends[partition]:
                break
            position = message.offset() + 1
            keys.append(event_key(json.loads(message.value())))
            if len(keys) >= CHECK_BATCH:
                missing += missing_keys(conn, keys)
                checked, keys = checked + len(keys), []
    return checked + len(keys), missing + missing_keys(conn, keys)


def rollup_difference(conn: psycopg.Connection, since: datetime) -> int:
    """since 뒤의 분마다 롤업과 실제 행 수를 비교해 다른 분의 수를 센다.

    두 테이블을 한 문장으로 읽는다. 그래야 그사이 consumer가 커밋해도 같은 시점을 비교한다.
    """
    row = conn.execute(
        """
        SELECT count(*) FROM (
            SELECT date_trunc('minute', rev_time) AS minute, operation, count(*) AS events
            FROM post_events WHERE rev_time >= %(since)s GROUP BY 1, 2
        ) AS counted
        FULL JOIN (
            SELECT minute, operation, events FROM post_counts_minute WHERE minute >= %(since)s
        ) AS rollup USING (minute, operation)
        WHERE counted.events IS DISTINCT FROM rollup.events
        """,
        {"since": since},
    ).fetchone()
    return row[0]


def main() -> int:
    since = datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(minutes=1)
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS chaos_probe")
        conn.execute("CREATE TABLE chaos_probe (n bigint PRIMARY KEY)")
        starts = db_offsets(conn)
        gaps_before = conn.execute("SELECT count(*) FROM ingest_gaps").fetchone()[0]
    print("probe_ready", flush=True)

    acked, errors = asyncio.run(write_until_stopped())

    kafka = Consumer(KAFKA_CONFIG)
    ends = {
        p: kafka.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=KAFKA_TIMEOUT_S)[1]
        for p in starts
    }
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        catch_up_s = wait_until_stored(conn, ends)
        stored = {n for (n,) in conn.execute("SELECT n FROM chaos_probe").fetchall()}
        checked, missing = compare_kafka_with_db(conn, kafka, starts, ends)
        rollup_wrong = rollup_difference(conn, since)
        gaps_after = conn.execute("SELECT count(*) FROM ingest_gaps").fetchone()[0]
        conn.execute("DROP TABLE chaos_probe")
    kafka.close()

    outage_start, outage_s = longest_gap(list(acked.values()))
    lost = [n for n in acked if n not in stored]
    report = {
        "write_outage_start": datetime.fromtimestamp(outage_start, UTC).isoformat(),
        "write_outage_s": round(outage_s, 1),
        "probe_errors": errors,
        "probe_acked": len(acked),
        "probe_acked_but_lost": len(lost),
        "events_checked": checked,
        "events_missing": len(missing),
        "events_missing_sample": missing[:5],
        "rollup_minutes_wrong": rollup_wrong,
        "new_ingest_gaps": gaps_after - gaps_before,
        "catch_up_after_stop_s": round(catch_up_s, 1),
    }
    print("probe_report " + json.dumps(report), flush=True)
    healthy = checked > 0 and not missing and rollup_wrong == 0 and gaps_after == gaps_before
    return 0 if healthy else 1


if __name__ == "__main__":
    sys.exit(main())
