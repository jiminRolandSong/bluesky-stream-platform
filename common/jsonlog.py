"""구조화 로그 (CLAUDE.md §6). 한 줄 = JSON 객체 하나라서 로그 수집기가 필드로 나눠 읽는다."""

import json
import sys
from datetime import UTC, datetime


def log(event: str, **fields) -> None:
    """event 이름과 필드를 JSON 한 줄로 표준 출력에 쓴다. 직렬화할 수 없는 값은 문자열로 바꾼다."""
    line = {"ts": datetime.now(UTC).isoformat(), "event": event, **fields}
    print(json.dumps(line, ensure_ascii=False, default=str), file=sys.stdout, flush=True)
