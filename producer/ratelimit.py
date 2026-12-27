"""수신 속도 상한. 밀린 이벤트를 받을 때 consumer를 너무 앞지르지 않게 한다 (ADR-007 producer 6)."""

import asyncio
import time

REFILL_WAIT_S = 1.0  # 몫을 다 쓰면 이만큼 기다렸다가 한꺼번에 채운다


class RateLimiter:
    """몫을 burst건까지 모아 두고, 1건에 하나씩 쓴다. 몫은 초당 max_per_second건씩 다시 찬다.

    그래서 짧게 몰리는 이벤트는 바로 통과하고, 오래 밀린 이벤트만 초당 상한에 걸린다.
    """

    def __init__(self, max_per_second: int, burst: int, clock=time.monotonic, sleep=asyncio.sleep):
        self.max_per_second = max_per_second
        self.burst = burst
        self.clock = clock
        self.sleep = sleep  # 시험에서 실제로 기다리지 않으려고 바꿔 끼운다
        self.allowance = float(burst)
        self.refilled_at = clock()

    async def wait(self) -> None:
        self._refill()
        while self.allowance < 1:
            await self.sleep(REFILL_WAIT_S)
            self._refill()
        self.allowance -= 1

    def _refill(self) -> None:
        now = self.clock()
        earned = (now - self.refilled_at) * self.max_per_second
        self.allowance = min(self.burst, self.allowance + earned)
        self.refilled_at = now
