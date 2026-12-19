from datetime import UTC, datetime, timedelta

import pytest

from consumer.tid import ALPHABET, tid_to_datetime


def encode_tid(micros: int, clock_id: int = 0) -> str:
    """시험용 인코더: tid_to_datetime의 역연산."""
    value = (micros << 10) | clock_id
    chars = []
    for _ in range(13):
        chars.append(ALPHABET[value % 32])
        value //= 32
    return "".join(reversed(chars))


def test_round_trip_keeps_microseconds():
    moment = datetime(2026, 12, 20, 1, 2, 3, 456789, tzinfo=UTC)
    micros = (moment - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)
    assert tid_to_datetime(encode_tid(micros, clock_id=1023)) == moment


def test_real_tid_is_plausible():
    # atproto 문서의 TID 예시. 2023년 이후, 2030년 이전이어야 한다.
    moment = tid_to_datetime("3jzfcijpj2z2a")
    assert datetime(2023, 1, 1, tzinfo=UTC) < moment < datetime(2030, 1, 1, tzinfo=UTC)


@pytest.mark.parametrize("bad", ["short", "3jzfcijpj2z2a0", "3jzfcijpj2z2!", "zzzzzzzzzzzzz"])
def test_invalid_tid_raises(bad):
    with pytest.raises(ValueError):
        tid_to_datetime(bad)
