"""us-east와 us-west를 같은 과거 구간으로 되감아 게시물 이벤트의 rev·cid를 비교한다 (ADR-008).

python -m meter.rev_compare 2026-12-26T15:37:00Z [시작 시각 ...]
"""

import asyncio
import sys
from datetime import datetime

from common.jsonlog import log
from meter.compare import RevComparison
from meter.config import (
    COMPARE_EDGE_S,
    COMPARE_EXAMPLES,
    COMPARE_SEEK_TOLERANCE_S,
    COMPARE_WINDOW_S,
    EAST_URL,
    POST,
    WEST_URL,
)
from meter.rewind import Rewinder, events, with_retry
from producer.envelope import unwrap


async def collect(region: str, url: str, start: float, comparison: RevComparison) -> None:
    """구간 시작 조금 앞에서 읽기 시작해, 이벤트 시각이 구간 끝을 넘을 때까지 모은다."""
    rewinder = Rewinder(url, [POST])
    await rewinder.start()
    # 목표를 허용 오차만큼 앞당겨, 오차가 나도 구간 시작을 놓치지 않게 한다.
    seq = await rewinder.seek(start - COMPARE_SEEK_TOLERANCE_S, COMPARE_SEEK_TOLERANCE_S)
    stream = events(url, [POST], seq)
    try:
        async for moment, _, raw, _ in stream:
            if moment >= start + COMPARE_WINDOW_S:
                break
            body = unwrap(raw)
            if body.get("collection") == POST:
                uri = f"at://{body['did']}/{POST}/{body['rkey']}"
                comparison.add(
                    region, uri, body["operation"], body.get("rev"), body.get("cid"), moment
                )
    finally:
        await stream.aclose()


async def compare(start: float) -> None:
    comparison = RevComparison(start + COMPARE_EDGE_S, start + COMPARE_WINDOW_S - COMPARE_EDGE_S)
    await asyncio.gather(
        collect("us-east", EAST_URL, start, comparison),
        collect("us-west", WEST_URL, start, comparison),
    )
    log("rev_compare", start=start, window_s=COMPARE_WINDOW_S, **comparison.result())
    for region, other in (("us-east", "us-west"), ("us-west", "us-east")):
        for key in comparison.only(region, other)[:COMPARE_EXAMPLES]:
            # 상대 지역에 같은 uri가 다른 rev로 있는지 함께 보여 준다.
            others = [k[2] for k in comparison.regions[other] if k[:2] == key[:2]]
            log("rev_only_example", region=region, key=key, other_revs=others)


async def main(starts: list[str]) -> None:
    for start in starts:
        moment = datetime.fromisoformat(start).timestamp()
        await with_retry(lambda moment=moment: compare(moment))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1:]))
