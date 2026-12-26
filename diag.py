"""임시 진단: us-west에만 있는 이벤트가 나중에 지워진 글인지 확인한다."""
import asyncio, collections, json, random, time, urllib.parse, urllib.request
from datetime import datetime
from meter.compare import RevComparison
from meter.config import *
from meter.rev_compare import collect
from meter.rewind import events, with_retry
from producer.envelope import event_type, unwrap

def exists(uris):
    found = set()
    for i in range(0, len(uris), 25):
        q = urllib.parse.urlencode([("uris", u) for u in uris[i:i+25]])
        with urllib.request.urlopen("https://public.api.bsky.app/xrpc/app.bsky.feed.getPosts?" + q, timeout=20) as r:
            found |= {p["uri"] for p in json.load(r)["posts"]}
    return found

async def later(url, start, uris):
    """start 이후 그 계정들의 delete·account·sync 이벤트."""
    dids = list({u.split("/")[2] for u in uris})[:100]
    out = collections.Counter(); seen = set()
    end = time.time() - 60
    full = url + "?" + urllib.parse.urlencode([("collections", POST), ("cursor", str(round(start*1e6)))] + [("dids", d) for d in dids])
    import websockets
    async with websockets.connect(full, subprotocols=["xrpc.v1.json"]) as ws:
        while True:
            try: m = await asyncio.wait_for(ws.recv(), 25)
            except TimeoutError: break
            raw = json.loads(m); b = unwrap(raw); k = event_type(raw)
            if k == "commit":
                u = f"at://{b['did']}/{b['collection']}/{b['rkey']}"
                if u in uris: out[(k, b["operation"])] += 1
            else:
                out[(k, json.dumps(b.get(k, {}).get("status") if isinstance(b.get(k), dict) else None))] += 1
    return dict(out)

async def main():
    for iso in ("2026-12-26T13:20:00Z", "2026-12-26T03:00:00Z", "2026-12-25T18:55:00Z"):
        start = datetime.fromisoformat(iso).timestamp()
        c = RevComparison(start + COMPARE_EDGE_S, start + COMPARE_WINDOW_S - COMPARE_EDGE_S)
        async def go():
            await asyncio.gather(collect("us-east", EAST_URL, start, c), collect("us-west", WEST_URL, start, c))
        await with_retry(go)
        only = c.only("us-west", "us-east"); uris = [k[0] for k in only]
        both = [k[0] for k in c.regions["us-east"].keys() & c.regions["us-west"].keys() if k[1] == "create"]
        control = random.Random(1).sample(both, 400)
        print("RESULT", iso, "west_only", len(only), "ops", dict(collections.Counter(k[1] for k in only)),
              "accounts", len({u.split('/')[2] for u in uris}), "exist_now", len(exists(uris)),
              "control_exist", len(exists(control)), "/400", flush=True)
        for name, url in (("east", EAST_URL), ("west", WEST_URL)):
            print("LATER", name, await with_retry(lambda url=url: later(url, start, set(uris))), flush=True)
asyncio.run(main())
