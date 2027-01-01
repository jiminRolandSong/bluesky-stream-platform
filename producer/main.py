"""producer 진입점: Jetstream에 붙어 받고, 끊기면 백오프로 다시 붙는다 (ADR-003, ADR-007).

python -m producer.main
"""

import asyncio
import signal
import time
from urllib.parse import urlencode

import psycopg
import websockets
from confluent_kafka import Producer

from common.jsonlog import log
from common.limits import WS_MAX_MESSAGE_BYTES
from common.metrics import start_metrics, stop_metrics
from producer import metrics, store
from producer.backoff import Backoff
from producer.config import (
    COLLECTIONS,
    CURSOR_SAVE_INTERVAL_S,
    CURSOR_SAVE_TIMEOUT_S,
    DATABASE_URL,
    JETSTREAM_URL,
    KAFKA_PRODUCER_CONFIG,
    OLDEST_KEPT_CURSOR,
    RECEIVE_BURST,
    RECEIVE_MAX_PER_S,
    SHUTDOWN_FLUSH_S,
    SOURCE,
    STABLE_CONNECTION_S,
    WS_PING_TIMEOUT_S,
)
from producer.ingest import Ingestor
from producer.ratelimit import RateLimiter


def jetstream_url(cursor: int | None) -> str:
    """구독 URL. 커서가 있으면 붙인다.

    커서는 inclusive라 그 이벤트가 한 번 더 온다. 이 중복은 DB 유일 제약이 흡수한다.
    """
    params = [("collections", c) for c in COLLECTIONS]
    if cursor is not None:
        params.append(("cursor", str(cursor)))
    return f"{JETSTREAM_URL}?{urlencode(params)}"


def cursor_too_old(exc: Exception) -> bool:
    """저장된 커서가 되감기 한도(36시간)를 넘어 연결을 거절당했는지 (ADR-003)."""
    return (
        isinstance(exc, websockets.exceptions.InvalidStatus)
        and exc.response.status_code == 400
        and b"CursorTooOld" in (exc.response.body or b"")
    )


def connection_was_useful(
    lasted_s: float, cursor_before: int | None, cursor_after: int | None
) -> bool:
    """이 연결 뒤에 재연결 대기를 처음 값(1초)으로 되돌릴지 정한다 (ADR-003).

    밀린 이벤트를 받을 때는 연결이 60초를 못 채우고 끊기는 일이 이어졌다(2026-12-27, 약 14초마다).
    데이터는 잘 받고 있으므로, 유지 시간만 보면 대기가 60초까지 늘어 따라잡지 못한다.
    커서가 그대로면 받은 것이 없다는 뜻이라 백오프를 계속 늘린다.
    """
    return lasted_s >= STABLE_CONNECTION_S or cursor_after != cursor_before


class CursorSaver:
    """1초마다 안전한 커서를 DB에 저장한다.

    수신과 따로 도는 작업이라, DB가 죽거나 응답을 멈춰도 수집은 멈추지 않는다 (ADR-007 producer 4).
    """

    def __init__(self, url: str):
        self.url = url
        self.conn: psycopg.AsyncConnection | None = None
        self.last_saved: int | None = None

    async def load(self) -> int | None:
        self.conn = await store.connect(self.url)
        return await store.load_cursor(self.conn, SOURCE)

    async def run(self, ingestor: Ingestor) -> None:
        while True:
            await asyncio.sleep(CURSOR_SAVE_INTERVAL_S)
            await self.save(ingestor)

    async def save(self, ingestor: Ingestor) -> None:
        try:
            async with asyncio.timeout(CURSOR_SAVE_TIMEOUT_S):
                await self._write(ingestor)
        except (psycopg.Error, OSError) as exc:  # TimeoutError도 OSError다
            # 저장을 못 하면 커서가 뒤처질 뿐이다. 재시작 때 재전송이 늘 뿐 유실은 없다.
            log("producer_cursor_save_failed", error=repr(exc))
            await self._drop_connection()

    async def _write(self, ingestor: Ingestor) -> None:
        if self.conn is None:
            self.conn = await store.connect(self.url)
        # 유실 구간을 먼저 남긴다. 커서만 저장되고 기록이 빠지면 유실이 숨겨진다.
        while ingestor.gaps:
            last_cursor, new_floor = ingestor.gaps[0]
            await store.record_gap(self.conn, SOURCE, last_cursor, new_floor)
            ingestor.gaps.pop(0)
        # 위 while이 끝난 뒤 여기까지 await가 없다. 그 사이에 새 유실 구간이 끼어들 수 없다.
        cursor = ingestor.tracker.safe_cursor()
        if cursor is not None and cursor != self.last_saved:
            await store.save_cursor(self.conn, SOURCE, cursor)
            self.last_saved = cursor

    async def _drop_connection(self) -> None:
        if self.conn is not None:
            await self.conn.close()
            self.conn = None


async def receive(ws, ingestor: Ingestor, kafka: Producer, limiter: RateLimiter) -> None:
    """연결 하나가 끊길 때까지 받는다."""
    async for message in ws:
        await limiter.wait()
        ingestor.handle(message)
        # 전달 콜백(ack)은 poll() 안에서 불린다. 메시지마다 기다리지 않고(0초) 쌓인 것만 처리한다.
        kafka.poll(0)


async def run(stop: asyncio.Event) -> None:
    saver = CursorSaver(DATABASE_URL)
    start_cursor = await saver.load()
    log("producer_start", source=SOURCE, cursor=start_cursor)
    kafka = Producer(KAFKA_PRODUCER_CONFIG)
    ingestor = Ingestor(kafka, start_cursor)
    metrics.observe_ingestor(ingestor)
    backoff = Backoff()
    limiter = RateLimiter(RECEIVE_MAX_PER_S, RECEIVE_BURST)
    saving = asyncio.create_task(saver.run(ingestor))
    cursor_expired = False

    while not stop.is_set():
        cursor_before = ingestor.tracker.safe_cursor()
        # 저장된 커서는 그대로 둔다. 첫 이벤트를 받기 전에 끊기면 처음부터 다시 판단하고,
        # 유실 구간(ingest_gaps)도 원래 커서부터 기록된다.
        url = jetstream_url(OLDEST_KEPT_CURSOR if cursor_expired else cursor_before)
        cursor_expired = False
        connected_at = time.monotonic()
        try:
            async with websockets.connect(
                url,
                subprotocols=["xrpc.v1.json"],
                max_size=WS_MAX_MESSAGE_BYTES,
                ping_timeout=WS_PING_TIMEOUT_S,
            ) as ws:
                metrics.CONNECTED.set(1)
                log("jetstream_connected", url=url)
                receiver = asyncio.create_task(receive(ws, ingestor, kafka, limiter))
                stopper = asyncio.create_task(stop.wait())
                await asyncio.wait({receiver, stopper, saving}, return_when=asyncio.FIRST_COMPLETED)
                stopper.cancel()
                if saving.done():
                    # 예상 못 한 예외로 저장이 끝났다. 커서가 영영 멈추므로 프로세스를 끝낸다.
                    saving.result()
                if receiver.done():
                    receiver.result()  # 예외가 있으면 여기서 올라온다
                else:
                    receiver.cancel()
        except (OSError, websockets.exceptions.WebSocketException) as exc:
            log("jetstream_disconnected", error=repr(exc))
            cursor_expired = cursor_too_old(exc)
        metrics.CONNECTED.set(0)
        if stop.is_set():
            break
        metrics.DISCONNECTS.add(1)
        lasted_s = time.monotonic() - connected_at
        if connection_was_useful(lasted_s, cursor_before, ingestor.tracker.safe_cursor()):
            backoff.reset()
        delay = backoff.next_delay()
        log("jetstream_reconnect_wait", seconds=round(delay, 2))
        try:
            await asyncio.wait_for(stop.wait(), timeout=delay)
        except TimeoutError:
            pass

    # 종료 순서가 중요하다: 남은 메시지를 보내 ack를 받은 "뒤에" 마지막 커서를 저장한다.
    # 주기 저장을 먼저 끝낸다. 같은 DB 연결을 둘이 동시에 쓰면 안 된다.
    saving.cancel()
    await asyncio.wait({saving})
    remaining = kafka.flush(SHUTDOWN_FLUSH_S)
    await saver.save(ingestor)
    log("producer_stop", unsent=remaining, cursor=saver.last_saved)


def main() -> None:
    stop = asyncio.Event()

    async def runner():
        # K8s는 파드를 멈출 때 SIGTERM을 보낸다. 받으면 연결을 닫고 깨끗이 끝낸다.
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)
        await run(stop)

    provider = start_metrics("producer")
    metrics.init_counters()
    asyncio.run(runner())
    # 마지막 커서를 저장한 뒤에 닫는다. 지표를 보내느라 커서 저장이 밀리면 안 된다.
    stop_metrics(provider)


if __name__ == "__main__":
    main()
