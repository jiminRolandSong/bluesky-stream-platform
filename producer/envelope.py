"""Jetstream 이벤트 → Kafka 메시지 봉투 변환과 검증 (ADR-005).

producer는 Jetstream 원본을 그대로 넣지 않고, 필드 이름과 형태를 고정한 봉투로 바꿔 넣는다.
consumer는 봉투만 알면 되고, Jetstream 형식이 바뀌어도 이 파일만 고치면 된다.
"""

from datetime import UTC, datetime, timedelta

SCHEMA_VERSION = 1
COMMIT_OPERATIONS = {"create", "update", "delete"}
TID_LENGTH = 13  # rev는 13자 TID다
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def event_type(raw: dict) -> str:
    """원본 이벤트의 종류(commit, account, identity, sync, info ...)를 돌려준다.

    v2 실제 형식은 {"$type": "message", "payload": {"$type": "...#commit", ...}}이다.
    바깥 "$type"은 늘 "message"라서 종류는 payload 안의 "$type"에서 읽는다
    (kind CI 첫 실행에서 바깥 값을 읽어 모든 이벤트를 건너뛴 버그가 있었다).
    "network.bsky.jetstream.subscribeEvents#commit"처럼 네임스페이스가 붙어 "#" 뒤만 쓴다.
    "$type"이 없으면 v1 형식의 "kind"를 본다.
    """
    tag = unwrap(raw).get("$type") or raw.get("$type") or raw.get("kind") or ""
    return tag.rsplit("#", 1)[-1]


def unwrap(raw: dict) -> dict:
    """이벤트 본문을 꺼낸다. 본문이 "payload" 아래에 있는 형식과 바로 있는 형식을 둘 다 받는다."""
    payload = raw.get("payload")
    return payload if isinstance(payload, dict) else raw


def time_to_us(value: str) -> int:
    """ISO 8601 시각("2026-08-13T06:47:43.959305Z")을 유닉스 마이크로초로 바꾼다.

    float을 거치지 않고 timedelta 나눗셈으로 계산해 마이크로초 단위가 반올림되지 않게 한다.
    """
    moment = datetime.fromisoformat(value)
    return (moment - EPOCH) // timedelta(microseconds=1)


def build_envelope(raw: dict, received_at: datetime) -> dict:
    """원본 이벤트로 봉투를 만든다. 값이 없거나 이상해도 예외를 내지 않고 None을 넣는다.

    빠진 값은 validate_event()가 한곳에서 찾아 사유로 돌려준다. 그래야 DLQ 사유가 일관된다.
    """
    kind = event_type(raw)
    body = unwrap(raw)
    raw_time = body.get("time")
    envelope = {
        "kind": "commit" if kind == "commit" else "account",
        "did": body.get("did"),
        "source_seq": body.get("seq"),
        "source_time_us": time_to_us(raw_time) if isinstance(raw_time, str) else None,
        "received_at": received_at.isoformat(),
        "schema_version": SCHEMA_VERSION,
    }
    if kind == "commit":
        collection, rkey, did = body.get("collection"), body.get("rkey"), body.get("did")
        envelope |= {
            "collection": collection,
            "rkey": rkey,
            "operation": body.get("operation"),
            "uri": f"at://{did}/{collection}/{rkey}",
            "rev": body.get("rev"),
            "cid": body.get("cid"),
            "record": body.get("record"),
        }
    else:
        # account·identity는 원본 객체를 종류 이름 아래에 그대로 담는다. 예: {"identity": {...}}
        envelope["record"] = {kind: body.get(kind)}
    return envelope


def validate_event(envelope: dict) -> list[str]:
    """봉투를 검사해 실패 사유 목록을 돌려준다. 빈 목록이면 통과다 (ADR-005).

    표준 라이브러리만 쓴다. 스키마 라이브러리를 들이면 리뷰어가 설명할 것이 늘어난다.
    """
    errors = []
    if envelope.get("schema_version") != SCHEMA_VERSION:
        errors.append("schema_version")
    if envelope.get("kind") not in ("commit", "account"):
        errors.append("kind")
    did = envelope.get("did")
    if not (isinstance(did, str) and did.startswith("did:")):
        errors.append("did")
    seq = envelope.get("source_seq")
    if not (isinstance(seq, int) and seq >= 0):
        errors.append("source_seq")
    if not isinstance(envelope.get("source_time_us"), int):
        errors.append("source_time_us")
    if envelope.get("kind") == "commit":
        errors += _commit_errors(envelope)
    elif envelope.get("kind") == "account":
        record = envelope.get("record")
        if not (isinstance(record, dict) and len(record) == 1):
            errors.append("record")
        elif next(iter(record)) not in ("account", "identity"):
            errors.append("account_type")
    return errors


def _commit_errors(envelope: dict) -> list[str]:
    """commit 봉투에만 있는 필드를 검사한다."""
    errors = []
    for field in ("collection", "rkey"):
        if not (isinstance(envelope.get(field), str) and envelope[field]):
            errors.append(field)
    operation = envelope.get("operation")
    if operation not in COMMIT_OPERATIONS:
        errors.append("operation")
    rev = envelope.get("rev")
    if not (isinstance(rev, str) and len(rev) == TID_LENGTH):
        errors.append("rev")
    expected_uri = f"at://{envelope.get('did')}/{envelope.get('collection')}/{envelope.get('rkey')}"
    if envelope.get("uri") != expected_uri or not envelope.get("uri", "").startswith("at://did:"):
        errors.append("uri")
    # create·update에는 본문과 CID가 있고, delete에는 없다.
    if operation in ("create", "update"):
        if not isinstance(envelope.get("record"), dict):
            errors.append("record")
        if not isinstance(envelope.get("cid"), str):
            errors.append("cid")
    elif operation == "delete" and envelope.get("record") is not None:
        errors.append("record")
    return errors
