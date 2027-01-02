# Runbook: when an alert email arrives

[한국어](alerts.md) · English

What to check first and what to do for each of the 8 alerts (ADR-015). The conditions are in [`alerts.tf`](../../infra/terraform/grafana/alerts.tf). Alert titles arrive in Korean, so each heading gives both.

## First (every alert)
1. Open the Grafana dashboard **Bluesky Stream Platform**. If **Delay behind real time** is falling, it is already recovering.
2. In the EC2 console, check that `bluesky-stream-node` is `running`. If a Spot reclaim stopped it, it starts again by itself. The longest interruption so far was about 16 minutes.
3. Connect to the node: EC2 → select the node → **Connect** → **Session Manager**. Look at the pods.
   ```
   sudo k3s kubectl -n bluesky get pods
   ```

**Time limit:** once ingestion has been down for **36 hours**, Jetstream can no longer replay the missed events and they are lost (ADR-003). A fix within that time is enough.

## By alert

### Loading stopped (저장이 멈춤)
The last stored event is older than 20 minutes.
- Read the logs of the pod whose `RESTARTS` is growing.
  ```
  sudo k3s kubectl -n bluesky logs deploy/producer --previous --tail=50
  sudo k3s kubectl -n bluesky logs deploy/consumer --previous --tail=50
  ```
- If it keeps dying with the same error, restarting will not help. Fix the code or the configuration. Example: [the 2026-12-27 outage](../results/2026-12-27-ingest-outage.en.md).
- After it is back, watch **Consumer lag**. Kafka keeps only 1 GB per partition, so if the producer is much faster than the consumer, messages are deleted before they are stored.

### Metrics missing (지표가 끊김)
The producer, consumer, or disk metrics have been absent for 20 minutes.
- If the node is off and does not come back, check the Spot request status in the EC2 console and whether the Budgets stop action ($25) ran.
- If the node is on and the apps are fine, look at the Collector. For `401`, follow the [token runbook](grafana-token.en.md).
  ```
  sudo k3s kubectl -n bluesky logs deploy/otel-collector --tail=50
  ```

### Data loss (데이터 유실)
A loss was recorded in `ingest_gaps`. Look at the latest records.
```
PG=$(sudo k3s kubectl -n bluesky get pod -l cnpg.io/instanceRole=primary -o name)
sudo k3s kubectl -n bluesky exec $PG -c postgres -- psql -U postgres -d bluesky -c "SELECT * FROM ingest_gaps ORDER BY detected_at DESC LIMIT 5"
```
- The missing range is between `last_cursor` and `new_floor`. If `source` starts with `kafka:` and `new_floor` is 0, Kafka was recreated on an empty disk. Follow the [Kafka loss runbook](kafka-lost.en.md).
- If the messages were deleted from Kafka and 36 hours have not passed, the cursor can be moved back to fetch them again. This changes the production database, so a person approves it first. An example is in [the 2026-12-27 record](../results/2026-12-27-ingest-outage.en.md).
- Whatever the outcome, write the cause in `docs/results/`.

### Disk low (디스크 부족)
A node disk is more than 88% full. In the email, `mountpoint` `/disk/data` is PostgreSQL and Kafka, and `/disk/root` is the OS disk.
- Check whether partition maintenance failed.
  ```
  sudo k3s kubectl -n bluesky get jobs
  ```
- If it did, find the cause with `logs job/<name>`, fix it, and run it once more.
  ```
  sudo k3s kubectl -n bluesky create job --from=cronjob/partition-maintenance partition-manual
  ```
- If maintenance succeeded and the disk is still full, data is growing faster than usual. Grow the disk (Terraform) or shorten retention (ADR-009).
- When the disk is full, Kafka does not start until at least 500 MB is free. If `logs kafka-0` shows `waiting for free disk`, it is waiting, not broken. Free up space first.
- Never delete PostgreSQL or Kafka files by hand.

### Freshness budget burning fast / slowly (신선도 예산을 빠르게 / 천천히 씀)
Too many new posts take longer than 30 seconds to be stored. No data is being lost.
- If **Consumer lag** is falling, it is catching up. Wait.
- If lag keeps growing, look at **Batch commit time**. If it went up, the database is slow.
- If lag is low but posts are late, the delay is before the producer. Look at **Disconnects**.

### Ingestion budget burning fast / slowly (수집 예산을 빠르게 / 천천히 씀)
Too many minutes had no message stored in Kafka.
- First check in EC2 whether there was a Spot reclaim.
- If the node is fine, look for disconnects and restarts in the producer log.

## Afterwards
Confirm in Grafana that the alert has cleared. If the pipeline was down for more than 20 minutes or anything was lost, record it in `docs/results/`.
