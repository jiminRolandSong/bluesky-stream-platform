"""us-east와 us-west를 10분 동안 함께 받아 같은 이벤트의 rev·cid를 비교한다 (ADR-008).

python -m meter.rev_compare
"""

import asyncio
import json
import time

import websockets

from common.jsonlog import log
from meter.compare import RevComparison
from meter.config import COMPARE_EDGE_S, COMPARE_WINDOW_S, EAST_URL, POST, WEST_URL
from producer.envelope import time_to_us, unwrap


async def collect(region: str, url: str, comparison: RevComparison) -> None:
    """창이 닫힐 때까지 받는다. 끊기면 예외로 끝난다: 빠진 구간이 있으면 비교가 성립하지 않는다."""
    async with websockets.connect(f"{url}?collections={POST}", subprotocols=["xrpc.v1.json"]) as ws:
        log("compare_connected", region=region)
        async for message in ws:
            body = unwrap(json.loads(message))
            if body.get("collection") != POST:
                continue
            key = (f"at://{body['did']}/{POST}/{body['rkey']}", body["operation"])
            comparison.add(region, key, body.get("rev"), body.get("cid"), time_to_us(body["time"]))
    raise ConnectionError(f"{region} closed before the window ended")


async def main() -> None:
    start_us = time.time_ns() // 1000
    edge_us = COMPARE_EDGE_S * 1_000_000
    comparison = RevComparison(
        start_us + edge_us, start_us + COMPARE_WINDOW_S * 1_000_000 - edge_us
    )
    tasks = [
        asyncio.create_task(collect("us-east", EAST_URL, comparison)),
        asyncio.create_task(collect("us-west", WEST_URL, comparison)),
    ]
    done, pending = await asyncio.wait(
        tasks, timeout=COMPARE_WINDOW_S, return_when=asyncio.FIRST_EXCEPTION
    )
    for task in pending:
        task.cancel()
    for task in done:
        task.result()
    log("rev_compare", window_s=COMPARE_WINDOW_S, **comparison.result())


if __name__ == "__main__":
    asyncio.run(main())
