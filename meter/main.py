"""측정 도구 진입점: likes·posts 양을 세고, 6시간마다 두 지역의 rev를 비교한다.

python -m meter.main
Kafka와 DB에는 쓰지 않는다.
결과(meter_hour, meter_rev_compare)는 JSON 로그, 결과 파일, 지표로 남는다.
"""

import asyncio
import json
import signal
import time
from datetime import UTC, datetime
from urllib.parse import urlencode

import websockets

from common.jsonlog import log
from common.metrics import start_metrics, stop_metrics
from meter import metrics
from meter.compare import RevComparison
from meter.config import (
    COMPARE_EDGE_S,
    COMPARE_EVERY_S,
    COMPARE_WINDOW_S,
    COUNT_COLLECTIONS,
    EAST_URL,
    POST,
    REPORT_INTERVAL_S,
    RESULTS_FILE,
    WEST_URL,
)
from meter.counts import VolumeCounter, classify
from producer.backoff import Backoff
from producer.config import STABLE_CONNECTION_S
from producer.envelope import time_to_us, unwrap


def record(event: str, **fields) -> None:
    """결과 한 줄을 로그와 결과 파일에 남긴다."""
    fields = {"ended_at": datetime.now(UTC).isoformat(), **fields}
    log(event, **fields)
    if RESULTS_FILE:
        with open(RESULTS_FILE, "a", encoding="utf-8") as file:
            file.write(json.dumps({"event": event, **fields}) + "\n")


async def tail(url: str, collections: list[str], handle, stop: asyncio.Event) -> None:
    """커서 없이 실시간만 받는다. 끊기면 producer와 같은 백오프로 다시 붙는다.

    측정은 빠진 시간을 메우지 않는다. 끊긴 시간은 보고의 seconds에 그대로 들어가므로,
    끊김 로그(meter_disconnected)가 있는 시간대는 결과 문서에서 걸러낸다.
    """
    full_url = f"{url}?{urlencode([('collections', c) for c in collections])}"
    backoff = Backoff()
    while not stop.is_set():
        connected_at = time.monotonic()
        try:
            async with websockets.connect(full_url, subprotocols=["xrpc.v1.json"]) as ws:
                log("meter_connected", url=full_url)
                async for message in ws:
                    handle(message)
                    if stop.is_set():
                        return
        except (OSError, websockets.exceptions.WebSocketException) as exc:
            log("meter_disconnected", url=full_url, error=repr(exc))
        if time.monotonic() - connected_at >= STABLE_CONNECTION_S:
            backoff.reset()
        await _sleep_or_stop(stop, backoff.next_delay())


async def _sleep_or_stop(stop: asyncio.Event, seconds: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        pass


class Meter:
    def __init__(self):
        self.counter = VolumeCounter()
        self.comparison: RevComparison | None = None  # 비교 창이 열려 있을 때만 있다

    def on_east(self, message: str | bytes) -> None:
        # 디스크 계산에 쓰므로 글자 수가 아니라 UTF-8 바이트로 센다.
        nbytes = len(message.encode() if isinstance(message, str) else message)
        try:
            raw = json.loads(message)
        except ValueError:
            raw = {"$type": "invalid_json"}
        collection, operation = classify(raw)
        self.counter.add(collection, operation, nbytes)
        metrics.EVENTS.add(1, {"collection": collection, "operation": operation})
        metrics.BYTES.add(nbytes, {"collection": collection})
        if collection == POST:
            self._remember("us-east", raw)

    def on_west(self, message: str | bytes) -> None:
        try:
            self._remember("us-west", json.loads(message))
        except ValueError:
            pass  # 비교에서만 빠진다. 양은 us-east 연결로만 센다

    def _remember(self, region: str, raw: dict) -> None:
        body = unwrap(raw)
        if self.comparison is None or body.get("collection") != POST:
            return
        uri = f"at://{body.get('did')}/{POST}/{body.get('rkey')}"
        time_us = time_to_us(body["time"]) if isinstance(body.get("time"), str) else 0
        key = (uri, body.get("operation"))
        self.comparison.add(region, key, body.get("rev"), body.get("cid"), time_us)


async def report_hourly(meter: Meter, stop: asyncio.Event) -> None:
    """1시간마다 센 값을 한 줄로 남긴다. seconds는 그 구간의 실제 길이(재시작 직후는 짧다)."""
    started = time.monotonic()
    while not stop.is_set():
        await _sleep_or_stop(stop, REPORT_INTERVAL_S)
        now = time.monotonic()
        record(
            "meter_hour",
            seconds=round(now - started),
            collections=meter.counter.take(),
        )
        started = now


async def compare_regions(meter: Meter, stop: asyncio.Event) -> None:
    """6시간마다 10분 동안 us-west 연결을 더 열고, 끝나면 비교 결과를 남긴다."""
    while not stop.is_set():
        start_us = time.time_ns() // 1000
        edge_us = COMPARE_EDGE_S * 1_000_000
        meter.comparison = RevComparison(
            start_us + edge_us, start_us + COMPARE_WINDOW_S * 1_000_000 - edge_us
        )
        west = asyncio.create_task(tail(WEST_URL, [POST], meter.on_west, stop))
        await _sleep_or_stop(stop, COMPARE_WINDOW_S)
        west.cancel()
        result, meter.comparison = meter.comparison.result(), None
        if stop.is_set():
            return  # 창이 다 차지 않은 결과는 남기지 않는다
        record("meter_rev_compare", window_s=COMPARE_WINDOW_S, **result)
        for name, value in result.items():
            metrics.REV_COMPARE.add(value, {"result": name})
        await _sleep_or_stop(stop, COMPARE_EVERY_S - COMPARE_WINDOW_S)


async def run(stop: asyncio.Event) -> None:
    meter = Meter()
    log("meter_start", collections=COUNT_COLLECTIONS)
    tasks = [
        asyncio.create_task(tail(EAST_URL, COUNT_COLLECTIONS, meter.on_east, stop)),
        asyncio.create_task(report_hourly(meter, stop)),
        asyncio.create_task(compare_regions(meter, stop)),
    ]
    done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
    for task in done:
        task.result()  # 예상 못 한 예외는 올려서 K8s가 재시작하게 한다
    log("meter_stop")


def main() -> None:
    stop = asyncio.Event()

    async def runner():
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)
        await run(stop)

    provider = start_metrics("meter")
    asyncio.run(runner())
    stop_metrics(provider)


if __name__ == "__main__":
    main()
