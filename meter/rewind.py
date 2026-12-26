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
    SEEK_FIRST_STEP,
    SEEK_MAX_TRIES,
    SEEK_TOLERANCE_S,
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


def interpolate_seq(points: list[tuple[float, int]], target: float) -> int:
    """(시각, seq) 점들로 target 시각의 seq를 추정한다. 바깥이면 가까운 두 점의 선을 늘린다."""
    points = sorted(points)
    right = next((i for i, (t, _) in enumerate(points) if t >= target), len(points) - 1)
    right = max(right, 1)
    (t0, s0), (t1, s1) = points[right - 1], points[right]
    return round(s0 + (s1 - s0) * (target - t0) / (t1 - t0))


async def events(url: str, collections: list[str], cursor: int | None):
    """(이벤트 시각(초), seq, 원본, 바이트)를 차례로 낸다. info처럼 seq가 없는 것은 건너뛴다."""
    params = [("collections", c) for c in collections]
    if cursor is not None:
        params.append(("cursor", str(cursor)))
    async with websockets.connect(
        f"{url}?{urlencode(params)}", subprotocols=["xrpc.v1.json"]
    ) as ws:
        while True:
            message = await asyncio.wait_for(ws.recv(), RECEIVE_TIMEOUT_S)
            raw = json.loads(message)
            body = unwrap(raw)
            if "seq" in body and "time" in body:
                # 디스크 계산에 쓰므로 글자 수가 아니라 UTF-8 바이트로 센다.
                nbytes = len(message.encode() if isinstance(message, str) else message)
                yield time_to_us(body["time"]) / 1e6, body["seq"], raw, nbytes


class Rewinder:
    """한 지역에서 시각 → seq를 찾는다. seq는 지역마다 다르므로 지역별로 하나씩 만든다."""

    def __init__(self, url: str, collections: list[str]):
        self.url = url
        self.collections = collections
        self.points: list[tuple[float, int]] = []

    async def first_event(self, cursor: int | None) -> tuple[float, int]:
        stream = events(self.url, self.collections, cursor)
        try:
            moment, seq, _, _ = await anext(stream)
            return moment, seq
        finally:
            await stream.aclose()

    async def start(self) -> float:
        """현재 시각과 seq를 읽고, 추정에 쓸 두 번째 점을 조금 뒤에서 하나 더 읽는다."""
        now, head = await self.first_event(None)
        self.points = [(now, head), await self.first_event(head - SEEK_FIRST_STEP)]
        return now

    async def seek(self, target: float, tolerance: float = SEEK_TOLERANCE_S) -> int:
        """target 시각 근처(±tolerance초)의 seq를 찾는다. 읽은 점은 다음 추정에 쓴다."""
        for _ in range(SEEK_MAX_TRIES):
            moment, seq = await self.first_event(interpolate_seq(self.points, target))
            if abs(moment - target) <= tolerance:
                return seq
            self.points.append((moment, seq))
        raise RuntimeError(f"seek failed: target={target}")
