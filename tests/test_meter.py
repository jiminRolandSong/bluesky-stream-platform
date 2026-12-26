from meter.compare import RevComparison
from meter.config import LIKE
from meter.counts import OTHER, VolumeCounter, classify
from meter.sample_volume import summarize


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


def test_rev_comparison_compares_every_rev_of_a_uri():
    cmp = RevComparison(inner_start=100, inner_end=200)
    # 같은 uri가 rev만 바뀌어 두 번 왔다. 두 지역에 순서가 다르게 와도 같은 것으로 본다.
    cmp.add("us-east", "at://a", "create", "rev1", "cid1", 150)
    cmp.add("us-east", "at://a", "create", "rev2", "cid1", 151)
    cmp.add("us-west", "at://a", "create", "rev2", "cid1", 150)
    cmp.add("us-west", "at://a", "create", "rev1", "cid1", 151)
    cmp.add("us-east", "at://did:plc:b/x/1", "create", "rev3", "cid3", 150)  # 안쪽, 서쪽에 없음
    cmp.add("us-west", "at://c", "create", "rev4", "cid4", 50)  # 가장자리라 세지 않음
    assert cmp.result() == {
        "matched": 2,
        "cid_different": 0,
        "east_only": 1,
        "west_only": 0,
        "rev_different": 0,
        "accounts_different": 1,
        "east_repeated": 1,
    }


def test_rev_comparison_reports_same_uri_with_another_rev():
    cmp = RevComparison(inner_start=100, inner_end=200)
    cmp.add("us-east", "at://did:plc:a/x/1", "create", "rev1", "cid1", 150)
    cmp.add("us-west", "at://did:plc:a/x/1", "create", "rev2", "cid1", 150)
    result = cmp.result()
    assert (result["matched"], result["rev_different"], result["accounts_different"]) == (0, 1, 1)


def test_summarize_counts_missing_collection_as_zero():
    samples = [
        {"collections": {LIKE: {"events": 240, "bytes": 24000}}},
        {"collections": {}},
    ]
    like = summarize(samples)[LIKE]
    assert (like["per_s_mean"], like["per_s_min"], like["per_s_max"]) == (1.0, 0.0, 2.0)
    assert like["events_per_day"] == 86400
