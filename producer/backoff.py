"""재연결 대기 시간: 1초에서 시작해 2배씩, 최대 60초, ±20% 지터 (ADR-003)."""

import random

from producer.config import BACKOFF_INITIAL_S, BACKOFF_JITTER, BACKOFF_MAX_S


class Backoff:
    def __init__(self, rng: random.Random | None = None):
        self.rng = rng or random.Random()
        self.base = BACKOFF_INITIAL_S

    def next_delay(self) -> float:
        """이번에 기다릴 시간을 돌려주고, 다음 기본값을 2배로 늘린다.

        지터를 주는 이유: 여러 클라이언트가 같은 장애 뒤 같은 순간에 몰려 다시 붙지 않게 한다.
        """
        delay = self.base * self.rng.uniform(1 - BACKOFF_JITTER, 1 + BACKOFF_JITTER)
        self.base = min(self.base * 2, BACKOFF_MAX_S)
        return delay

    def reset(self) -> None:
        """연결이 충분히 오래 유지됐으면 처음 값으로 되돌린다."""
        self.base = BACKOFF_INITIAL_S
