from meter.compare import RevComparison
from meter.config import LIKE
from meter.counts import OTHER, VolumeCounter, classify
from meter.sample_volume import interpolate_seq, summarize


def frame(collection="app.bsky.feed.like", operation="create"):
    """실제 v2 프레임 모양: 바깥 $type은 message, 내용은 payload 안에 있다."""
    payload = {
        "$type": "network.bsky.jetstream.subscribeEvents#commit",
        "did": "did:plc:abc",
        "seq": 1,
        "time": "2026-12-26T00:00:00Z",
        "collection": collection,
        "operation": operation,
        "rkey": "3lxyz",
        "rev": "3lxyzabcdefgh",
    }
    return {"$type": "message", "payload": payload}


def test_classify_commit_and_other():
    assert classify(frame()) == ("app.bsky.feed.like", "create")
    assert classify(frame("app.bsky.feed.post", "delete")) == ("app.bsky.feed.post", "delete")
    identity = {"$type": "message", "payload": {"$type": "x#identity", "did": "did:plc:a"}}
    assert classify(identity) == (OTHER, "identity")


def test_counter_take_resets():
    counter = VolumeCounter()
    counter.add("app.bsky.feed.like", "create", 100)
    counter.add("app.bsky.feed.like", "delete", 50)
    counter.add("app.bsky.feed.post", "create", 400)
    totals = counter.take()
    assert totals["app.bsky.feed.like"] == {
        "events": 2,
        "bytes": 150,
        "operations": {"create": 1, "delete": 1},
    }
    assert totals["app.bsky.feed.post"]["events"] == 1
    assert counter.take() == {}


def test_rev_comparison_counts_matches_differences_and_edges():
    cmp = RevComparison(inner_start_us=100, inner_end_us=200)
    a, b, c = ("at://a", "create"), ("at://b", "create"), ("at://c", "create")
    cmp.add("us-east", a, "rev1", "cid1", 150)
    cmp.add("us-west", a, "rev1", "cid1", 151)
    cmp.add("us-east", b, "rev2", "cid2", 150)
    cmp.add("us-west", b, "rev9", "cid2", 150)
    cmp.add("us-east", c, "rev3", "cid3", 150)  # 안쪽, 서쪽에 없음
    cmp.add("us-west", ("at://d", "create"), "rev4", "cid4", 50)  # 가장자리라 세지 않음
    assert cmp.result() == {
        "matched": 2,
        "rev_equal": 1,
        "rev_different": 1,
        "cid_different": 0,
        "east_only": 1,
        "west_only": 0,
    }


def test_rev_comparison_keeps_first_sighting():
    """재연결로 같은 이벤트가 다시 와도 처음 본 값으로 비교한다."""
    cmp = RevComparison(0, 10)
    key = ("at://a", "create")
    cmp.add("us-east", key, "rev1", "cid1", 5)
    cmp.add("us-east", key, "rev-other", "cid1", 6)
    cmp.add("us-west", key, "rev1", "cid1", 5)
    assert cmp.result()["rev_equal"] == 1


def test_interpolate_seq_inside_and_outside_known_points():
    points = [(200.0, 3000), (100.0, 1000)]
    assert interpolate_seq(points, 150.0) == 2000
    assert interpolate_seq(points, 50.0) == 0
    assert interpolate_seq(points, 250.0) == 4000


def test_summarize_counts_missing_collection_as_zero():
    samples = [
        {"collections": {LIKE: {"events": 240, "bytes": 24000}}},
        {"collections": {}},
    ]
    like = summarize(samples)[LIKE]
    assert (like["per_s_mean"], like["per_s_min"], like["per_s_max"]) == (1.0, 0.0, 2.0)
    assert like["events_per_day"] == 86400
