"""수신 속도 상한. 밀린 이벤트를 받을 때 consumer를 너무 앞지르지 않게 한다 (ADR-007 producer 6)."""

import asyncio
import time


class RateLimiter:
    """1초마다 정해진 건수까지만 통과시키고, 넘으면 그 1초가 끝날 때까지 기다리게 한다."""

    def __init__(self, max_per_second: int, clock=time.monotonic, sleep=asyncio.sleep):
        self.max_per_second = max_per_second
        self.clock = clock
        self.sleep = sleep  # 시험에서 실제로 기다리지 않으려고 바꿔 끼운다
        self.window_start = clock()
        self.count = 0

    async def wait(self) -> None:
        elapsed = self.clock() - self.window_start
        if elapsed < 1 and self.count >= self.max_per_second:
            await self.sleep(1 - elapsed)
            elapsed = 1
        if elapsed >= 1:
            self.window_start = self.clock()
            self.count = 0
        self.count += 1
