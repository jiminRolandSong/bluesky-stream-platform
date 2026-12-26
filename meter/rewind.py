"""Jetstream을 과거의 특정 시각으로 되감아 읽는다 (최대 36시간)."""

import asyncio
import json
from urllib.parse import urlencode

import websockets

from common.jsonlog import log
from meter.config import (
    MEASURE_MAX_TRIES,
    MEASURE_RETRY_WAIT_S,
    RECEIVE_TIMEOUT_S,
)
from producer.envelope import time_to_us, unwrap


async def with_retry(measure):
    """measure()를 실행한다. 연결이 실패하면 조금 기다렸다가 처음부터 다시 한다."""
    for attempt in range(1, MEASURE_MAX_TRIES + 1):
        try:
            return await measure()
        except (OSError, websockets.exceptions.WebSocketException) as exc:  # TimeoutError 포함
            log("measure_retry", attempt=attempt, error=repr(exc))
            await asyncio.sleep(MEASURE_RETRY_WAIT_S * attempt)
    raise RuntimeError("measurement failed after retries")


async def events(url: str, collections: list[str], start: float):
    """start 시각부터 (이벤트 시각(초), 원본, 바이트)를 차례로 낸다.

    v2 커서에는 seq 대신 유닉스 마이크로초도 넣을 수 있다. info처럼 시각이 없는 메시지는 건너뛴다.
    """
    params = [("collections", c) for c in collections] + [("cursor", str(round(start * 1e6)))]
    async with websockets.connect(
        f"{url}?{urlencode(params)}", subprotocols=["xrpc.v1.json"]
    ) as ws:
        while True:
            message = await asyncio.wait_for(ws.recv(), RECEIVE_TIMEOUT_S)
            raw = json.loads(message)
            body = unwrap(raw)
            if "time" in body:
                # 디스크 계산에 쓰므로 글자 수가 아니라 UTF-8 바이트로 센다.
                nbytes = len(message.encode() if isinstance(message, str) else message)
                yield time_to_us(body["time"]) / 1e6, raw, nbytes
