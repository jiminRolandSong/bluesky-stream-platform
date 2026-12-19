"""ack를 기다리는 seq를 추적해 "안전한 커서"를 계산한다 (ADR-007 producer 2~3).

파티션이 3개라 Kafka ack가 seq 순서대로 오지 않는다. 그래서 마지막 ack가 아니라
"아직 ack가 안 온 가장 작은 seq - 1"을 커서로 쓴다. 그 값까지는 전부 Kafka에 들어갔다는 뜻이다.
"""


class AckTracker:
    def __init__(self, start_cursor: int | None):
        # 지금까지 보낸 seq 중 가장 큰 값. 재시작 직후에는 저장된 커서에서 시작한다.
        self.highest_sent = start_cursor
        self.pending: set[int] = set()

    def sent(self, seq: int) -> None:
        """Kafka로 보냈다(아직 ack 전)."""
        self.pending.add(seq)
        if self.highest_sent is None or seq > self.highest_sent:
            self.highest_sent = seq

    def acked(self, seq: int) -> None:
        """Kafka가 받았다고 답했다."""
        self.pending.discard(seq)

    def safe_cursor(self) -> int | None:
        """여기까지는 전부 Kafka에 들어갔다고 확신할 수 있는 seq. 아직 아무것도 없으면 None."""
        if self.pending:
            return min(self.pending) - 1
        return self.highest_sent
