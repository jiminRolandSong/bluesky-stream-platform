"""us-east와 us-west에서 같은 게시물 이벤트의 rev·cid가 같은지 비교한다 (ADR-008).

ADR-008의 멱등 키 (uri, rev)는 "rev는 PDS가 발급하므로 어느 인스턴스에서 받아도 같다"에 기댄다.
"""

from dataclasses import dataclass, field


@dataclass
class Seen:
    rev: str | None
    cid: str | None
    time_us: int


@dataclass
class RevComparison:
    # 창 가장자리를 판단할 기준 시각(유닉스 마이크로초)
    inner_start_us: int
    inner_end_us: int
    regions: dict[str, dict[tuple, Seen]] = field(
        default_factory=lambda: {"us-east": {}, "us-west": {}}
    )

    def add(self, region: str, key: tuple, rev, cid, time_us: int) -> None:
        """key = (uri, operation). 같은 게시물의 create와 delete는 따로 비교한다."""
        self.regions[region].setdefault(key, Seen(rev, cid, time_us))

    def result(self) -> dict[str, int]:
        east, west = self.regions["us-east"], self.regions["us-west"]
        both = east.keys() & west.keys()
        rev_equal = sum(1 for k in both if east[k].rev == west[k].rev)
        cid_equal = sum(1 for k in both if east[k].cid == west[k].cid)
        return {
            "matched": len(both),
            "rev_equal": rev_equal,
            "rev_different": len(both) - rev_equal,
            "cid_different": len(both) - cid_equal,
            "east_only": self._only(east, west),
            "west_only": self._only(west, east),
        }

    def _only(self, mine: dict, other: dict) -> int:
        """창 안쪽(가장자리 제외)에 있는데 상대 쪽에는 없는 이벤트 수."""
        return sum(
            1
            for k, seen in mine.items()
            if k not in other and self.inner_start_us <= seen.time_us <= self.inner_end_us
        )
