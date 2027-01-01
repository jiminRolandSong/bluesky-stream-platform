# Full disk, replica outage and a long-open transaction, CI (2027-01-01)

[한국어](2027-01-01-phase6-disk-replica-tx.md)

**Result: when Kafka restarted on a full disk, it could lose its topics.** Before the fix, 8 of 10 runs did not recover. After the fix, all 10 runs recovered on their own with 0 events lost. The replica outage and the long-open transaction also lost 0 events in all 10 runs each.

This was measured on kind clusters in GitHub Actions, not on the production server. The verdict method is the one in [ADR-017](../adr/017-chaos-verification.en.md).

## 10 repetitions (fixed code)

| Fault | Events compared | Lost | Wrong rollup minutes | Longest gap between store times: median (min–max) | Longest time from event to storage |
|---|---|---|---|---|---|
| Disk full for 60 s | 386,820 | **0** | 0 | 87.3 s (69.2–423.3) | 430.9 s |
| Replica down for 60 s | 200,255 | **0** | 0 | 1.3 s (1.0–6.9) | 13.6 s |
| `REPACK (CONCURRENTLY)` during a 60 s read transaction, 5 s lock wait limit | 197,349 | **0** | 0 | 5.9 s (5.1–6.0) | 13.2 s |
| Same, no lock wait limit | 197,243 | **0** | 0 | 54.4 s (53.8–54.8) | 58.4 s |

- Event counts are totals over the 10 runs. Posts missed by the recorder, recorder reconnects, events sent to the DLQ and new `ingest_gaps` were all 0.
- One event entered Kafka twice in the disk experiment, and none in the others. An event that enters twice is still stored once in the DB.
- The replica and transaction runs were repeated on the commit before the disk fix (2859d0e). On the fixed commit (fc702fc), the PR check ran each of them once more, all with 0 lost.
- Output: [raw folder](2027-01-01-phase6-disk-replica-tx-raw/). Runs: [replica and transaction](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/53060075645), [disk, fixed](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/53079098078), [disk, before the fix](https://github.com/jiminRolandSong/bluesky-stream-platform/actions/runs/53067773145)

## Full disk: Kafka loses its topics

A 4 GB disk shared by Kafka and both DBs was filled completely for 60 seconds and then freed. In production the three also share one data disk.

1. When the disk fills, Kafka fails to write and stops, and Kubernetes starts it again.
2. While starting on a full disk, the metadata log that holds the topic list can be truncated. Locally it shrank from 6,458 to 1,049 bytes, and from 8,192 to 0 bytes.
3. The data directories of topics missing from the list are set aside as ownerless (`-stray`).
4. Freeing space does not bring the topics back. The producer keeps restarting with `UNKNOWN_TOPIC_OR_PART`, and events not yet stored in the DB can no longer be read from Kafka.

**Fix:** Kafka is not started until at least 500 MB is free (`deploy/k8s/kafka/statefulset.yaml`).

| | Before the fix | After the fix |
|---|---|---|
| CI, 10 repetitions | 2 recovered, **8 did not** (from run 3 on) | **all 10 recovered** |
| Local, Kafka only, 2 instances each | both lost their topics within 4 rounds | 2 instances × 5 rounds, topics kept in all 10 |

- Do not read the 8 failed CI runs as 8 independent incidents. The topics disappeared in run 3 and the same cluster was used afterwards. Storage never resumed in those 8 runs, so their loss could not be counted.
- After the fix, storage resumed a median of 33 s (28–372 s) after the space was freed.
- **Later runs took longer.** The longest gap was 69.2–94.5 s in runs 1–7, and 131.7, 193.3 and 423.3 s in runs 8–10. The primary DB pod is not recreated between runs, so its restart count grew to 6, and the likely cause is Kubernetes waiting longer before each restart (not confirmed separately).
- So if the disk fills repeatedly or stays full for long, the DB may come back several minutes after the space is freed.

## Replica outage

The replica was removed for 60 seconds and then brought back. Replication is asynchronous, so the primary kept storing without waiting. The returning replica caught up in 4–7 s.

## Long-open transaction

`REPACK (CONCURRENTLY)` locks the whole table at the end. While a read transaction is open it waits for that lock, and INSERTs that arrive later queue behind it.

- **No limit:** REPACK finished after 55 s, and storage stopped in the meantime. A longer read transaction would have stopped it for longer.
- **`lock_timeout` of 5 s:** REPACK gave up, and storage continued after about 5 s.

Always set `lock_timeout` when running REPACK in production.

## Failed runs

- **First version of the disk experiment (tmpfs):** only 1 of 10 runs passed, then 3 of 4. The disk was made from memory, so what was written counted as the pods' memory, which is also the likely reason both DBs died together. We treated this as a problem of the test environment and switched to a real disk image (ext4). Two of the failures were script mistakes (counting the effect after the restart, and a recorder left over from the previous run).
- **First 2 runs of the transaction experiment:** they failed looking for an hourly partition that a new DB does not have yet. The script now picks a partition that exists.
- The failed output is kept in the raw folder (`before-fix-*`, `pr0-*`).

## What this experiment does not prove

- This is a 4 GB disk filled for 60 seconds. It was not measured on production's 70 GB disk or on k3s. In production the container images are on the same disk, so Kubernetes may also evict pods when it fills.
- The 500 MB wait is checked only when Kafka starts. It does not stop the disk from filling again afterwards. Freeing space early, on the 88% alert, comes first ([runbook](../runbooks/alerts.en.md)).
- Ten successes out of ten do not make the probability of loss 0 (ADR-017).
