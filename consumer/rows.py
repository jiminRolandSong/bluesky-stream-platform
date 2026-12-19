"""봉투(ADR-005) → DB 행 값. SQL은 sql/ 폴더에 있고, 여기서는 값만 만든다."""

from datetime import datetime

from consumer.tid import tid_to_datetime

HASHTAG_FEATURE = "app.bsky.richtext.facet#tag"


def post_event_params(envelope: dict) -> dict:
    """post_events 한 행.

    rev_time은 rev(TID)에서 계산한다. 재처리해도 같은 파티션에 간다 (ADR-008).
    """
    record = envelope.get("record")
    return {
        "uri": envelope["uri"],
        "rev": envelope["rev"],
        "rev_time": tid_to_datetime(envelope["rev"]),
        "did": envelope["did"],
        "rkey": envelope["rkey"],
        "operation": envelope["operation"],
        "cid": envelope.get("cid"),
        "record": record,
        "created_at": created_at(record),
        "langs": langs(record),
        "hashtags": hashtags(record),
        "source_seq": envelope["source_seq"],
        "source_time_us": envelope["source_time_us"],
        "received_at": datetime.fromisoformat(envelope["received_at"]),
    }


def account_event_params(envelope: dict) -> dict:
    """account_events 한 행. record는 {"account": {...}} 또는 {"identity": {...}} 하나다."""
    ((kind, payload),) = envelope["record"].items()
    return {
        "did": envelope["did"],
        "source_time_us": envelope["source_time_us"],
        "kind": kind,
        "payload": payload,
        "source_seq": envelope["source_seq"],
        "received_at": datetime.fromisoformat(envelope["received_at"]),
    }


def created_at(record: dict | None) -> datetime | None:
    """record.createdAt. 클라이언트가 넣는 값이라 형식이 틀리면 버리지 않고 NULL로 둔다."""
    value = (record or {}).get("createdAt")
    try:
        return datetime.fromisoformat(value) if isinstance(value, str) else None
    except ValueError:
        return None


def langs(record: dict | None) -> list[str] | None:
    value = (record or {}).get("langs")
    if isinstance(value, list):
        return [lang for lang in value if isinstance(lang, str)]
    return None


def hashtags(record: dict | None) -> list[str] | None:
    """본문의 해시태그. 텍스트에서 '#'을 찾지 않고 facet(앱이 붙인 구조화 정보)에서 읽는다."""
    tags = []
    for facet in (record or {}).get("facets") or []:
        if not isinstance(facet, dict):
            continue
        for feature in facet.get("features") or []:
            if not isinstance(feature, dict) or feature.get("$type") != HASHTAG_FEATURE:
                continue
            if isinstance(feature.get("tag"), str):
                tags.append(feature["tag"])
    return tags or None
