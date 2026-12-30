"""장애 실험 탐침의 검사 시험. 유실과 중복 집계를 실제로 잡아내는지 본다 (chaos/probe.py)."""

from datetime import timedelta

from chaos.probe import event_key, longest_gap, missing_keys, rollup_difference
from consumer.batch import process_batch
from tests.test_consumer_batch import NOW, post, records

SINCE = NOW - timedelta(minutes=2)


def test_longest_gap_finds_outage():
    assert longest_gap([1.0, 1.5, 9.5, 10.0]) == (1.5, 8.0)


def test_missing_keys_reports_only_events_not_in_db(db):
    stored, lost = post("a"), post("b")
    process_batch(db, records(stored), lambda _: None)
    keys = [event_key(stored), event_key(lost)]
    assert missing_keys(db, keys) == [event_key(lost)]


def test_missing_keys_checks_account_events(db):
    account = {"kind": "account", "did": "did:plc:abc", "source_time_us": 7}
    assert missing_keys(db, [event_key(account)]) == [("account", "did:plc:abc", 7)]


def test_rollup_difference_counts_wrong_minutes(db):
    process_batch(db, records(post("a"), post("b")), lambda _: None)
    assert rollup_difference(db, SINCE) == 0
    db.execute("UPDATE post_counts_minute SET events = events + 1")
    assert rollup_difference(db, SINCE) == 1
    db.execute("DELETE FROM post_counts_minute")
    assert rollup_difference(db, SINCE) == 1
