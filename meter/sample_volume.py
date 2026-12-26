"""지난 35시간의 posts·likes 양을 30분마다 2분씩 표본으로 잰다 (ADR-004).

python -m meter.sample_volume
Jetstream은 36시간까지 되감을 수 있다. 이틀을 기다리는 대신 과거의 여러 시점으로 되감아,
각 시점에서 이벤트 시각 기준 2분을 읽고 센다.
"""

import asyncio
import json
import time
from statistics import median
from urllib.parse import urlencode

import websockets

from common.jsonlog import log
from meter.config import (
    EAST_URL,
    LIKE,
    POST,
    RECEIVE_TIMEOUT_S,
    SAMPLE_EVERY_S,
    SAMPLE_LENGTH_S,
    SAMPLE_MAX_TRIES,
    SAMPLE_PARALLEL,
    SAMPLE_RETRY_WAIT_S,
    SAMPLE_SPAN_S,
    SEEK_MAX_TRIES,
    SEEK_TOLERANCE_S,
)
from meter.counts import VolumeCounter, classify
from producer.envelope import time_to_us, unwrap


def interpolate_seq(points: list[tuple[float, int]], target: float) -> int:
    """(시각, seq) 점들로 target 시각의 seq를 추정한다. 바깥이면 가까운 두 점의 선을 늘린다."""
    points = sorted(points)
    right = next((i for i, (t, _) in enumerate(points) if t >= target), len(points) - 1)
    right = max(right, 1)
    (t0, s0), (t1, s1) = points[right - 1], points[right]
    return round(s0 + (s1 - s0) * (target - t0) / (t1 - t0))


async def events(cursor: int | None):
    """(이벤트 시각(초), seq, 원본, 바이트)를 차례로 낸다. info처럼 seq가 없는 것은 건너뛴다."""
    params = [("collections", POST), ("collections", LIKE)]
    if cursor is not None:
        params.append(("cursor", str(cursor)))
    url = f"{EAST_URL}?{urlencode(params)}"
    async with websockets.connect(url, subprotocols=["xrpc.v1.json"]) as ws:
        while True:
            message = await asyncio.wait_for(ws.recv(), RECEIVE_TIMEOUT_S)
            raw = json.loads(message)
            body = unwrap(raw)
            if "seq" in body and "time" in body:
                # 디스크 계산에 쓰므로 글자 수가 아니라 UTF-8 바이트로 센다.
                nbytes = len(message.encode() if isinstance(message, str) else message)
                yield time_to_us(body["time"]) / 1e6, body["seq"], raw, nbytes


async def first_event(cursor: int | None) -> tuple[float, int]:
    stream = events(cursor)
    try:
        moment, seq, _, _ = await anext(stream)
        return moment, seq
    finally:
        await stream.aclose()


async def seek(target: float, points: list[tuple[float, int]]) -> int:
    """target 시각 근처에서 시작하는 seq를 찾는다. 찾은 점은 points에 더해 다음 추정에 쓴다."""
    for _ in range(SEEK_MAX_TRIES):
        seq = interpolate_seq(points, target)
        moment, found = await first_event(seq)
        if abs(moment - target) <= SEEK_TOLERANCE_S:
            return found
        points.append((moment, found))
    raise RuntimeError(f"seek failed: target={target}")


async def count_from(seq: int) -> dict:
    """seq부터 이벤트 시각으로 SAMPLE_LENGTH_S초를 읽고 센다."""
    counter = VolumeCounter()
    started = None
    stream = events(seq)
    try:
        async for moment, _, raw, nbytes in stream:
            started = started or moment
            if moment >= started + SAMPLE_LENGTH_S:
                break
            counter.add(*classify(raw), nbytes)
    finally:
        await stream.aclose()
    return {"started_at": started, "collections": counter.take()}


async def take_sample(target: float, points: list[tuple[float, int]]) -> dict:
    for attempt in range(1, SAMPLE_MAX_TRIES + 1):
        try:
            return await count_from(await seek(target, points))
        except (OSError, websockets.exceptions.WebSocketException) as exc:  # TimeoutError 포함
            log("volume_sample_retry", target=target, attempt=attempt, error=repr(exc))
            await asyncio.sleep(SAMPLE_RETRY_WAIT_S * attempt)
    raise RuntimeError(f"sample failed: target={target}")


def summarize(samples: list[dict]) -> dict:
    """컬렉션별 초당 평균·중앙값·최소·최대와 하루 환산값."""
    summary = {}
    for name in (POST, LIKE, "other"):
        rows = [s["collections"].get(name, {"events": 0, "bytes": 0}) for s in samples]
        rates = [row["events"] / SAMPLE_LENGTH_S for row in rows]
        mean = sum(rates) / len(rates)
        mean_bytes = sum(row["bytes"] for row in rows) / len(rows) / SAMPLE_LENGTH_S
        summary[name] = {
            "per_s_mean": round(mean, 1),
            "per_s_median": round(median(rates), 1),
            "per_s_min": round(min(rates), 1),
            "per_s_max": round(max(rates), 1),
            "events_per_day": round(mean * 86400),
            "gb_per_day": round(mean_bytes * 86400 / 1e9, 2),
        }
    return summary


async def main() -> None:
    now, head = await first_event(None)
    # 두 번째 기준점: 조금 뒤로 간 자리. 이 두 점의 기울기로 먼 과거의 seq를 추정하기 시작한다.
    points = [(now, head), await first_event(head - 1_000_000)]
    targets = [
        now - SAMPLE_SPAN_S + i * SAMPLE_EVERY_S for i in range(SAMPLE_SPAN_S // SAMPLE_EVERY_S)
    ]
    limit = asyncio.Semaphore(SAMPLE_PARALLEL)

    async def one(target: float) -> dict:
        async with limit:
            sample = await take_sample(target, points)
        log("volume_sample", **sample)
        return sample

    began = time.monotonic()
    samples = await asyncio.gather(*(one(t) for t in reversed(targets)))
    log(
        "volume_summary",
        samples=len(samples),
        sample_s=SAMPLE_LENGTH_S,
        first=min(s["started_at"] for s in samples),
        last=max(s["started_at"] for s in samples),
        took_s=round(time.monotonic() - began),
        collections=summarize(samples),
    )


if __name__ == "__main__":
    asyncio.run(main())
