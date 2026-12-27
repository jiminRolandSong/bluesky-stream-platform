"""us-east와 us-west가 같은 게시물 이벤트를 같은 rev로 보내는지 비교한다 (ADR-008).

ADR-008의 멱등 키 (uri, rev)는 "rev는 PDS가 발급하므로 어느 인스턴스에서 받아도 같다"에 기댄다.
같은 uri가 rev만 바뀌어 여러 번 올 수 있다. 그래서 uri별
첫 이벤트가 아니라 (uri, 동작, rev) 집합을 비교한다.
"""

from dataclasses import dataclass, field


@dataclass
class RevComparison:
    # 이 시각(유닉스 초) 안의 이벤트만 "한쪽에만 있음"으로 센다. 가장자리는 상대 쪽 창 밖일 수 있다.
    inner_start: float
    inner_end: float
    # 지역 → {(uri, 동작, rev): (cid, 시각)}
    regions: dict[str, dict[tuple, tuple]] = field(
        default_factory=lambda: {"us-east": {}, "us-west": {}}
    )

    def add(self, region: str, uri: str, operation: str, rev, cid, moment: float) -> None:
        self.regions[region].setdefault((uri, operation, rev), (cid, moment))

    def only(self, region: str, other: str) -> list[tuple]:
        """창 안쪽에 있는데 상대 지역에는 없는 키."""
        mine, theirs = self.regions[region], self.regions[other]
        return [
            key
            for key, (_, moment) in mine.items()
            if key not in theirs and self.inner_start <= moment <= self.inner_end
        ]

    def result(self) -> dict[str, int]:
        east, west = self.regions["us-east"], self.regions["us-west"]
        both = east.keys() & west.keys()
        east_only = self.only("us-east", "us-west")
        west_pairs = {key[:2] for key in west}
        return {
            "matched": len(both),
            "cid_different": sum(1 for key in both if east[key][0] != west[key][0]),
            "east_only": len(east_only),
            "west_only": len(self.only("us-west", "us-east")),
            # east_only 중 us-west에 같은 (uri, 동작)이 다른 rev로 있는 수와, 그 계정 수
            "rev_different": sum(1 for key in east_only if key[:2] in west_pairs),
            "accounts_different": len({key[0].split("/")[2] for key in east_only}),
            # 같은 (uri, 동작)이 rev만 바뀌어 다시 온 수
            "east_repeated": len(east) - len({key[:2] for key in east}),
        }
