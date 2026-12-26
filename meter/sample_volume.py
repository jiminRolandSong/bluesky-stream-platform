"""지난 35시간의 posts·likes 양을 30분마다 2분씩 표본으로 잰다 (ADR-004).

python -m meter.sample_volume
Jetstream은 36시간까지 되감을 수 있다. 이틀을 기다리는 대신 과거의 여러 시점으로 되감아,
각 시점에서 이벤트 시각 기준 2분을 읽고 센다.
"""

import asyncio
import time
from statistics import median

import websockets

from common.jsonlog import log
from meter.config import (
    EAST_URL,
    LIKE,
    POST,
    SAMPLE_EVERY_S,
    SAMPLE_LENGTH_S,
    SAMPLE_MAX_TRIES,
    SAMPLE_PARALLEL,
    SAMPLE_RETRY_WAIT_S,
    SAMPLE_SPAN_S,
)
from meter.counts import VolumeCounter, classify
from meter.rewind import Rewinder, events


async def count_from(seq: int) -> dict:
    """seq부터 이벤트 시각으로 SAMPLE_LENGTH_S초를 읽고 센다."""
    counter = VolumeCounter()
    started = None
    stream = events(EAST_URL, [POST, LIKE], seq)
    try:
        async for moment, _, raw, nbytes in stream:
            started = started or moment
            if moment >= started + SAMPLE_LENGTH_S:
                break
            counter.add(*classify(raw), nbytes)
    finally:
        await stream.aclose()
    return {"started_at": started, "collections": counter.take()}


async def take_sample(target: float, rewinder: Rewinder) -> dict:
    for attempt in range(1, SAMPLE_MAX_TRIES + 1):
        try:
            return await count_from(await rewinder.seek(target))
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
    rewinder = Rewinder(EAST_URL, [POST, LIKE])
    now = await rewinder.start()
    targets = [
        now - SAMPLE_SPAN_S + i * SAMPLE_EVERY_S for i in range(SAMPLE_SPAN_S // SAMPLE_EVERY_S)
    ]
    limit = asyncio.Semaphore(SAMPLE_PARALLEL)

    async def one(target: float) -> dict:
        async with limit:
            sample = await take_sample(target, rewinder)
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
