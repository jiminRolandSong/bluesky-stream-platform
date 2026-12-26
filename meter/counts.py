"""메시지를 컬렉션별로 센다. 메시지 내용은 저장하지 않는다."""

from producer.envelope import event_type, unwrap

OTHER = "other"  # 컬렉션 필터와 상관없이 오는 account·identity·info 등


def classify(raw: dict) -> tuple[str, str]:
    """(컬렉션, 동작)을 돌려준다. commit이 아니면 (other, 종류)."""
    kind = event_type(raw)
    if kind != "commit":
        return OTHER, kind or "unknown"
    body = unwrap(raw)
    return body.get("collection") or OTHER, body.get("operation") or "unknown"


class VolumeCounter:
    """한 보고 구간 동안 컬렉션별 건수·바이트·동작별 건수를 모은다."""

    def __init__(self):
        self.totals: dict[str, dict] = {}

    def add(self, collection: str, operation: str, nbytes: int) -> None:
        entry = self.totals.setdefault(collection, {"events": 0, "bytes": 0, "operations": {}})
        entry["events"] += 1
        entry["bytes"] += nbytes
        entry["operations"][operation] = entry["operations"].get(operation, 0) + 1

    def take(self) -> dict[str, dict]:
        """지금까지 센 값을 돌려주고 0으로 되돌린다."""
        totals, self.totals = self.totals, {}
        return totals
