from datetime import UTC, datetime

from producer.envelope import build_envelope, event_type, time_to_us, validate_event

RECEIVED = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
DID = "did:plc:abc123"


def commit_event(**overrides):
    payload = {
        "did": DID,
        "seq": 42,
        "time": "2026-12-20T00:00:01.000001Z",
        "operation": "create",
        "collection": "app.bsky.feed.post",
        "rkey": "3lxyz",
        "rev": "3lxyzabcde222",
        "cid": "bafyrei...",
        "record": {"text": "hello", "createdAt": "2026-12-20T00:00:00Z"},
    }
    payload |= overrides
    return {"$type": "network.bsky.jetstream.subscribeEvents#commit", **payload}


def test_event_type_strips_namespace_and_falls_back_to_kind():
    assert event_type({"$type": "network.bsky.jetstream.subscribeEvents#commit"}) == "commit"
    assert event_type({"$type": "identity"}) == "identity"
    assert event_type({"kind": "account"}) == "account"


def test_time_to_us_keeps_microseconds():
    assert time_to_us("1970-01-01T00:00:01.000001Z") == 1_000_001


def test_valid_create_passes():
    envelope = build_envelope(commit_event(), RECEIVED)
    assert validate_event(envelope) == []
    assert envelope["uri"] == f"at://{DID}/app.bsky.feed.post/3lxyz"
    assert envelope["source_seq"] == 42
    assert envelope["source_time_us"] == time_to_us("2026-12-20T00:00:01.000001Z")


def test_payload_wrapper_is_unwrapped():
    raw = {"$type": "commit", "payload": commit_event()}
    assert validate_event(build_envelope(raw, RECEIVED)) == []


def test_valid_delete_has_no_record_or_cid():
    raw = commit_event(operation="delete")
    del raw["record"], raw["cid"]
    assert validate_event(build_envelope(raw, RECEIVED)) == []


def test_delete_with_record_fails():
    assert "record" in validate_event(build_envelope(commit_event(operation="delete"), RECEIVED))


def test_missing_fields_are_reported_not_raised():
    errors = validate_event(build_envelope({"$type": "commit"}, RECEIVED))
    for field in ("did", "source_seq", "source_time_us", "collection", "rkey", "operation", "rev"):
        assert field in errors


def test_bad_operation_and_rev_fail():
    errors = validate_event(build_envelope(commit_event(operation="move", rev="short"), RECEIVED))
    assert "operation" in errors
    assert "rev" in errors


def test_account_and_identity_events_pass():
    for kind in ("account", "identity"):
        raw = {"$type": kind, "did": DID, "seq": 7, "time": "2026-12-20T00:00:00Z", kind: {"x": 1}}
        envelope = build_envelope(raw, RECEIVED)
        assert envelope["kind"] == "account"
        assert envelope["record"] == {kind: {"x": 1}}
        assert validate_event(envelope) == []


def test_v2_message_wrapper_reads_inner_type():
    """실제 v2 프레임: 바깥 "$type"은 "message", 종류는 payload 안에 있다."""
    raw = {"$type": "message", "payload": commit_event()}
    assert event_type(raw) == "commit"
    envelope = build_envelope(raw, RECEIVED)
    assert validate_event(envelope) == []
    info = {"$type": "message", "payload": {"$type": "x#info", "name": "OutdatedCursor"}}
    assert event_type(info) == "info"
