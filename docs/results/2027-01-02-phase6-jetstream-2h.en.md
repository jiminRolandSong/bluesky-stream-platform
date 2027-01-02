# Cutting Jetstream off for 2 hours, CI (2027-01-02)

[한국어](2027-01-02-phase6-jetstream-2h.md)

**Result: all 10 runs with the final check lost no events.** In 7 of the 10 runs before that, 7,976 events were not in the database. All of them belonged to posts or accounts that changed during the outage, and the server appears to leave such events out when it replays.

This was measured on a kind cluster in GitHub Actions, not on the production server.

## Method

Packets between the producer and Jetstream were really dropped for 2 hours (7,200 seconds). After the block was lifted, the test waited until the producer had received the whole backlog. Events received separately by the recorder, which was never cut off, were compared with the database one by one (ADR-017).

## Results

| Runs | Count | Events compared | Not in the database | Of those, lost | Wrong rollups | `ingest_gaps` | Delay of the event stored latest |
|---|---|---|---|---|---|---|---|
| Final check | 10 | 12,065,490 | 0 | **0** | 0 | 0 rows | 7,218–7,270 s |
| Before that, nothing missing | 3 | 3,658,176 | 0 | **0** | 0 | 0 rows | 7,233–7,252 s |
| Before that, events missing | 7 | 11,023,658 | **7,976** (677–1,267 per run) | see below | 0 | 0 rows | 7,201–7,263 s |
| First run | 1 | not compared | not compared | not compared | not compared | not compared | not compared |

- The first run failed because of the test tool. Receiving the backlog of about 1.5 million events takes around 47 minutes, and the test waited only 30. The wait was made longer.
- Each of the 7 runs with missing events also had 1 event in the DLQ. It was not thrown away, so it does not count as lost.
- Runs that ran at the same time received the same events. The sums above are not counts of distinct events.

## The 7,976 missing events

When Jetstream replays, it leaves out old events of posts that have since been deleted or edited. The recorder has those events because it received them live. The pipeline replays 2 hours later and does not get them.

- For all 7,976, the recorder has a later edit or deletion of the same post, or a later event of the same account.
- Exactly 1,192 events were missing in 3 separate runs. Events dropped by chance would be unlikely to give the same number.
- The 18 sample events kept in the logs were requested from the server again about 13 hours later. **None of the 18 arrived**, while 34,009 other events in the same range did ([output](2027-01-02-phase6-jetstream-2h-raw/resend-18-events.txt)).

The other 7,958 were not listed in the logs, so they could not be requested again. That is why these 7 runs are not reported as "0 lost". Since then, the recorder immediately requests missing events again, and only the ones that still do not arrive are counted separately from loss and shown in the table (ADR-017). In the 10 runs with the final check nothing was missing, so this check was never needed.

Output: [raw folder](2027-01-02-phase6-jetstream-2h-raw/)

## What this experiment does not prove

- Replayed history may be incomplete. A post deleted during a long outage can end up with a delete and no create.
- The production server was not cut off for 2 hours.
- 10 successful runs do not mean the probability of loss is 0 (ADR-017).
