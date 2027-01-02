"""그림자 기록기의 시험. 유실을 넣으면 잡아내는지, 끊겨도 이어 적는지 본다 (chaos/shadow.py)."""

import asyncio
import json
from datetime import timedelta
from urllib.parse import parse_qs, urlparse

import pytest
import websockets

from chaos import shadow
from chaos.probe import event_key
from consumer.batch import process_batch
from producer.envelope import build_envelope
from tests.test_consumer_batch import NOW, post, records

SINCE = NOW - timedelta(minutes=2)
SEND_BEFORE_DROP = 3


def frame(seq: int, kind: str = "commit", **extra) -> str:
    payload = {
        "$type": f"network.bsky.jetstream.subscribeEvents#{kind}",
        "seq": seq,
        "did": "did:plc:abc",
        "time": "2026-12-20T00:00:01.000001Z",
    }
    if kind == "commit":
        payload |= {"collection": "app.bsky.feed.post", "rkey": f"r{seq}", "rev": "3lxyzabcde222"}
    return json.dumps({"$type": "message", "payload": payload | extra})


@pytest.mark.parametrize("kind", ["commit", "account", "identity"])
def test_key_matches_what_the_pipeline_stores(kind):
    """따로 짠 해석이 파이프라인의 키와 같은 모양이어야 비교가 된다."""
    message = frame(7, kind)
    assert shadow.parse(message) == (7, event_key(build_envelope(json.loads(message), NOW)))


def test_ignores_sync_and_stops_on_info():
    assert shadow.parse(frame(7, "sync")) is None
    with pytest.raises(RuntimeError):
        shadow.parse(frame(7, "info", name="OutdatedCursor"))


def test_reconnects_from_last_seq(tmp_path, monkeypatch):
    """서버가 끊으면 마지막 seq부터 다시 받는다. 겹친 이벤트는 하나로 합쳐진다."""
    stop = tmp_path / "stop"
    monkeypatch.setattr(shadow, "STOP_FILE", stop)
    monkeypatch.setattr(shadow, "RECONNECT_WAIT_S", 0)
    cursors = []

    async def server(ws):
        cursor = parse_qs(urlparse(ws.request.path).query).get("cursor", ["1"])[0]
        cursors.append(cursor)
        for seq in range(int(cursor), int(cursor) + SEND_BEFORE_DROP):
            await ws.send(frame(seq))
        if len(cursors) == 2:
            await asyncio.sleep(0.2)
            stop.touch()

    async def scenario():
        async with websockets.serve(server, "127.0.0.1", 0, subprotocols=["xrpc.v1.json"]) as srv:
            port = srv.sockets[0].getsockname()[1]
            return await shadow.record(f"ws://127.0.0.1:{port}/", tmp_path / "out")

    reconnects = asyncio.run(scenario())
    assert cursors[:2] == ["1", "3"]
    assert reconnects >= 1
    assert sorted(shadow.load(tmp_path / "out")) == [1, 2, 3, 4, 5]


def shadow_of(*envelopes) -> dict[int, tuple]:
    return {e["source_seq"]: event_key(e) for e in envelopes}


def test_compare_finds_lost_event(db):
    a, b, c = (post(rkey, source_seq=seq) for seq, rkey in enumerate("abc", start=1))
    process_batch(db, records(a, c), lambda _: None)
    result = shadow.compare_with_db(db, shadow_of(a, b, c), SINCE)
    assert result["missing_seqs"] == [2]
    assert result["not_in_shadow"] == 0
    assert result["rollup_minutes_wrong"] == 0


def test_compare_finds_hole_in_shadow(db):
    a, b, c = (post(rkey, source_seq=seq) for seq, rkey in enumerate("abc", start=1))
    process_batch(db, records(a, b, c), lambda _: None)
    result = shadow.compare_with_db(db, shadow_of(a, c), SINCE)
    assert result["missing_seqs"] == []
    assert result["not_in_shadow"] == 1


def test_compare_finds_double_count(db):
    a = post("a", source_seq=1)
    process_batch(db, records(a), lambda _: None)
    db.execute("UPDATE post_counts_minute SET events = events + 1")
    assert shadow.compare_with_db(db, shadow_of(a), SINCE)["rollup_minutes_wrong"] == 1


def test_record_stops_at_until_seq(tmp_path, monkeypatch):
    """마지막 seq가 오지 않아도 그보다 뒤의 이벤트가 오면 끝난다."""
    monkeypatch.setattr(shadow, "STOP_FILE", tmp_path / "stop")

    async def server(ws):
        for seq in (1, 2, 4, 5):
            await ws.send(frame(seq))
        await ws.wait_closed()

    async def scenario():
        async with websockets.serve(server, "127.0.0.1", 0, subprotocols=["xrpc.v1.json"]) as srv:
            url = f"ws://127.0.0.1:{srv.sockets[0].getsockname()[1]}/"
            await asyncio.wait_for(shadow.record(url, tmp_path / "out", 1, until_seq=3), 5)

    asyncio.run(scenario())
    assert sorted(shadow.load(tmp_path / "out")) == [1, 2, 4]


POST_URI = "at://did:plc:a/app.bsky.feed.post/"


def test_removed_later_finds_edits_deletes_and_account_events():
    events = {
        1: ("post", POST_URI + "1", "r1"),  # 뒤에 지워진 글
        2: ("post", POST_URI + "2", "r2"),  # 그대로 남은 글
        3: ("post", "at://did:plc:b/app.bsky.feed.post/3", "r3"),  # 뒤에 계정 이벤트
        4: ("post", POST_URI + "1", "r4"),
        5: ("account", "did:plc:b", 1000),
    }
    assert shadow.removed_later(events, {1, 2, 3, 4, 5}) == {1, 3}


def test_only_events_the_server_withholds_are_excused(tmp_path, monkeypatch):
    """다시 요청했을 때 오는 이벤트를 DB가 놓쳤다면 유실이다."""
    stop = tmp_path / "stop"
    stop.touch()
    monkeypatch.setattr(shadow, "STOP_FILE", stop)
    monkeypatch.setattr(shadow, "RESEND_FILE", tmp_path / "resend")
    events = {
        1: ("post", POST_URI + "1", "r1"),
        2: ("post", POST_URI + "2", "r2"),
        3: ("post", POST_URI + "3", "r3"),
        4: ("post", POST_URI + "1", "r4"),
        5: ("post", POST_URI + "2", "r5"),
    }

    async def resend(_url, path, start_cursor, until_seq):
        assert (start_cursor, until_seq, stop.exists()) == (1, 3, False)
        path.write_text(json.dumps([2, *events[2]]))  # 2번만 다시 온다

    monkeypatch.setattr(shadow, "record", resend)
    # 2는 서버가 주므로 유실, 3은 안 오지만 글이 그대로라 설명되지 않는다
    assert shadow.withheld_by_server("ws://unused", events, {1, 2, 3}) == {1}


def test_outdated_cursor_is_expected_only_when_starting_in_the_past(monkeypatch):
    info = frame(1, "info", name="OutdatedCursor")
    with pytest.raises(RuntimeError):
        shadow.parse(info)
    monkeypatch.setattr(shadow, "START_HOURS_AGO", 37.0)
    assert shadow.parse(info) is None


def test_expired_cursor_extrapolates_past_the_limit(monkeypatch):
    async def seq_at(_url, hours_ago):
        return 1_000_000 - round(hours_ago * 100)

    monkeypatch.setattr(shadow, "seq_at", seq_at)
    monkeypatch.setattr(shadow, "START_HOURS_AGO", 37.0)
    assert asyncio.run(shadow.expired_cursor("ws://unused")) == 1_000_000 - 3700
