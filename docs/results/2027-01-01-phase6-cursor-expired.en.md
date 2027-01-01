# An outage beyond the replay limit (36 hours), CI (2027-01-01)

[한국어](2027-01-01-phase6-cursor-expired.md)

**Result: before the fix, the producer could not recover on its own from an outage of more than 36 hours, and it did not record the lost range either.** After the fix, all 10 runs recovered on their own, each left one row in `ingest_gaps`, and 0 of the events the server still kept were lost.

This was measured on kind clusters in GitHub Actions, not on the production server.

## What was wrong

Jetstream replays only the last 36 hours. What it does with an older cursor depends on the kind of cursor.

| Cursor | Beyond the limit |
|---|---|
| `seq` (what we use) | Rejects the connection with HTTP 400 `CursorTooOld` |
| Timestamp (microseconds) | Announces `OutdatedCursor` and sends from the oldest event it keeps |

The producer handled only the second case, so after a rejection it kept reconnecting with the same cursor forever. ADR-003 described it the same way and has been [corrected](../adr/003-jetstream-cursor-reconnect.en.md).

**Fix:** after a `CursorTooOld` rejection, the producer reconnects with a very old timestamp cursor. The existing `OutdatedCursor` handling then records the lost range and continues.

## Method

Instead of waiting 37 hours, the producer was stopped, the cursor in the DB was set to the `seq` from about 37 hours ago, and the producer was started again. That `seq` was estimated from the values 33 and 35 hours ago. The server's rejection and `ingest_gaps` confirm that it really was beyond the limit.

The recorder separately received 50,000 events, starting from the oldest one the server keeps, and compared them with the DB. Each run receives almost the same events again, so the tables were emptied first.

## Results

| Code | Recovered | Events compared | Lost | Wrong rollup minutes | `ingest_gaps` | From stopping the producer to storing again: median (min–max) |
|---|---|---|---|---|---|---|
| Before the fix | **0 / 1** | not comparable | not comparable | not comparable | none | did not resume within 600 s |
| After the fix | **10 / 10** | 500,000 | **0** | 0 | 1 row every time | 17 s (7–21) |

- "0 lost" is about the events the server still keeps. Events beyond the limit cannot be received, and that range is recorded in `ingest_gaps`.
- Recorder reconnects, posts missed by the recorder and events sent to the DLQ were all 0.
- One earlier check of the fixed code also passed. In the very first run of the experiment the recorder itself was rejected for the same reason and could not start, which is how the problem was found.
- **37 hours was not always beyond the limit.** About 2 hours later, the PR check failed because a cursor from 37 hours ago was not rejected ([output](2027-01-01-phase6-cursor-expired-raw/pr-37h-not-expired.txt)). The server's floor did not move once during the 10 repetitions, so the server seems to delete old events in large chunks rather than gradually. Read 36 hours as the minimum time events are kept. Since then the experiment goes back 60 hours. The first check after that change also failed, because the script looked for the record without waiting for the producer to reconnect (1 second). That is fixed ([output](2027-01-01-phase6-cursor-expired-raw/pr-60h-checked-too-early.txt)).
- Output: [raw folder](2027-01-01-phase6-cursor-expired-raw/). Runs: [10 repetitions](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/53109235589), [before the fix](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/53108380561)

## What this experiment does not prove

- There was no real 37-hour outage. What might happen to the disk or other parts in that time was not observed.
- Catching up on the full 36 hours was not observed. Only the first 50,000 events were compared. Missed events are received at no more than 500 per second (ADR-007), so millions of them take hours.
- Filling in events beyond the limit later is not covered. Jetstream has an archive with older events, but it needs an API key and we have not tried it.
- Ten successes out of ten do not make the probability of loss 0 (ADR-017).
