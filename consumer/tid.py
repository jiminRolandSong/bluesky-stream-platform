"""TID(rev) → 시각 변환 (ADR-008).

rev는 atproto TID다: 64비트 정수를 base32-sortable 문자 13개로 쓴 것.
위에서 1비트는 0, 다음 53비트가 유닉스 마이크로초, 마지막 10비트는 시계 ID다.
이 시각(rev_time)이 post_events의 파티션 키다. 서버가 발급한 값이라 재처리해도 같다.
"""

from datetime import UTC, datetime, timedelta

# base32-sortable: 문자 순서가 곧 숫자 순서라서 TID를 문자열로 정렬해도 시간 순이 된다.
ALPHABET = "234567abcdefghijklmnopqrstuvwxyz"
CLOCK_ID_BITS = 10
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def tid_to_datetime(tid: str) -> datetime:
    """TID 문자열에서 시각(UTC)을 꺼낸다. 형식이 틀리면 ValueError."""
    if len(tid) != 13:
        raise ValueError(f"TID must be 13 characters: {tid!r}")
    value = 0
    for char in tid:
        digit = ALPHABET.find(char)
        if digit < 0:
            raise ValueError(f"invalid TID character {char!r} in {tid!r}")
        value = value * 32 + digit
    if value >> 63:
        raise ValueError(f"TID top bit must be 0: {tid!r}")
    micros = value >> CLOCK_ID_BITS
    return EPOCH + timedelta(microseconds=micros)
