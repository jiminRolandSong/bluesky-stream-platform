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
from common.metrics import start_metrics, stop_metrics
from producer import metrics, store
from producer.backoff import Backoff
from producer.config import (
    COLLECTIONS,
    CURSOR_SAVE_INTERVAL_S,
    DATABASE_URL,
    JETSTREAM_URL,
    KAFKA_PRODUCER_CONFIG,
    SHUTDOWN_FLUSH_S,
    SOURCE,
    STABLE_CONNECTION_S,
)
from producer.ingest import Ingestor


def jetstream_url(cursor: int | None) -> str:
    """구독 URL. 커서가 있으면 붙인다.

    커서는 inclusive라 그 이벤트가 한 번 더 온다. 이 중복은 DB 유일 제약이 흡수한다.
    """
    params = [("collections", c) for c in COLLECTIONS]
    if cursor is not None:
        params.append(("cursor", str(cursor)))
    return f"{JETSTREAM_URL}?{urlencode(params)}"


class CursorSaver:
    """1초마다 안전한 커서를 DB에 저장한다.

    DB가 잠깐 죽어도 수집은 멈추지 않는다 (ADR-007 producer 4).
    """

    def __init__(self, url: str):
        self.url = url
        self.conn: psycopg.Connection | None = None
        self.last_saved: int | None = None
        self.last_attempt = 0.0

    def load(self) -> int | None:
        self.conn = store.connect(self.url)
        return store.load_cursor(self.conn, SOURCE)

    def maybe_save(self, ingestor: Ingestor, force: bool = False) -> None:
        now = time.monotonic()
        if not force and now - self.last_attempt < CURSOR_SAVE_INTERVAL_S:
            return
        self.last_attempt = now
        try:
            if self.conn is None or self.conn.closed:
                self.conn = store.connect(self.url)
            # 유실 구간을 먼저 남긴다. 커서만 저장되고 기록이 빠지면 유실이 숨겨진다.
            while ingestor.gaps:
                last_cursor, new_floor = ingestor.gaps[0]
                store.record_gap(self.conn, SOURCE, last_cursor, new_floor)
                ingestor.gaps.pop(0)
            cursor = ingestor.tracker.safe_cursor()
            if cursor is not None and cursor != self.last_saved:
                store.save_cursor(self.conn, SOURCE, cursor)
                self.last_saved = cursor
        except psycopg.Error as exc:
            # 저장을 못 하면 커서가 뒤처질 뿐이다. 재시작 때 재전송이 늘 뿐 유실은 없다.
            log("producer_cursor_save_failed", error=str(exc))
            self.conn = None


async def receive(ws, ingestor: Ingestor, kafka: Producer, saver: CursorSaver) -> None:
    """연결 하나가 끊길 때까지 받는다."""
    async for message in ws:
        ingestor.handle(message)
        # 전달 콜백(ack)은 poll() 안에서 불린다. 메시지마다 기다리지 않고(0초) 쌓인 것만 처리한다.
        kafka.poll(0)
        saver.maybe_save(ingestor)


async def run(stop: asyncio.Event) -> None:
    saver = CursorSaver(DATABASE_URL)
    start_cursor = saver.load()
    log("producer_start", source=SOURCE, cursor=start_cursor)
    kafka = Producer(KAFKA_PRODUCER_CONFIG)
    ingestor = Ingestor(kafka, start_cursor)
    metrics.observe_ingestor(ingestor)
    backoff = Backoff()

    while not stop.is_set():
        url = jetstream_url(ingestor.tracker.safe_cursor())
        connected_at = time.monotonic()
        try:
            async with websockets.connect(url, subprotocols=["xrpc.v1.json"]) as ws:
                log("jetstream_connected", url=url)
                metrics.CONNECTED.set(1)
                receiver = asyncio.create_task(receive(ws, ingestor, kafka, saver))
                stopper = asyncio.create_task(stop.wait())
                await asyncio.wait({receiver, stopper}, return_when=asyncio.FIRST_COMPLETED)
                stopper.cancel()
                if receiver.done():
                    receiver.result()  # 예외가 있으면 여기서 올라온다
                else:
                    receiver.cancel()
        except (OSError, websockets.exceptions.WebSocketException) as exc:
            log("jetstream_disconnected", error=repr(exc))
        metrics.CONNECTED.set(0)
        if stop.is_set():
            break
        metrics.DISCONNECTS.add(1)
        if time.monotonic() - connected_at >= STABLE_CONNECTION_S:
            backoff.reset()
        delay = backoff.next_delay()
        log("jetstream_reconnect_wait", seconds=round(delay, 2))
        try:
            await asyncio.wait_for(stop.wait(), timeout=delay)
        except TimeoutError:
            pass

    # 종료 순서가 중요하다: 남은 메시지를 보내 ack를 받은 "뒤에" 마지막 커서를 저장한다.
    remaining = kafka.flush(SHUTDOWN_FLUSH_S)
    saver.maybe_save(ingestor, force=True)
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
