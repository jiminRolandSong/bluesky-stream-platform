# Runbook: restore from the S3 backup to a point in time (rehearsal)

[한국어](pitr-rehearsal.md) · English

Pretend the production node is lost, and bring the database back on an empty server using only the S3 backup. The production database is not changed. We measure the time it takes (RTO) and the time lost (RPO), and compare the restored data with production.

- Cost: about $0.05 per hour (t4g.medium On-Demand, 60 GB EBS, public IPv4)
- The temporary server can only read the backup bucket. It shuts down and is deleted by itself after 8 hours.

## 1. Create the temporary server (PC)
```
cp infra/terraform/main/backend.hcl infra/terraform/restore/backend.hcl
terraform -chdir=infra/terraform/restore init -backend-config=backend.hcl
terraform -chdir=infra/terraform/restore plan      # 5 to add, 0 to change, 0 to destroy
terraform -chdir=infra/terraform/restore apply
```

## 2. Restore (temporary server)
Connect from the EC2 console → `bluesky-stream-restore` → **Connect** → **Session Manager**. The target time is in UTC and must be more than 10 minutes ago. The restore fails if it needs WAL that has not reached S3 yet.
```
cd /tmp && git clone --depth 1 https://github.com/jiminRolandSong/bluesky-stream-platform.git && cd bluesky-stream-platform
sudo nohup bash chaos/pitr-restore.sh 2027-01-02T03:00:00Z > /tmp/pitr.log 2>&1 &
tail -f /tmp/pitr.log
```
In the 2027-01-02 rehearsal the database was ready after 23 min 29 s ([results](../results/2027-01-02-phase5-failover-pitr.en.md)). The restore continues if the session drops. Connect again and read `/tmp/pitr.log`. It ends with the `cutoff`, the fingerprints and the positions to resume from.

## 3. Compare with production (production node)
Use the `cutoff` from step 2. This only reads the partitions of the last few hours.
```
curl -sfLO https://raw.githubusercontent.com/jiminRolandSong/bluesky-stream-platform/main/chaos/pitr-check.sql
primary=$(sudo k3s kubectl -n bluesky get pod -l cnpg.io/cluster=pg,cnpg.io/instanceRole=primary -o name)
sudo k3s kubectl -n bluesky exec -i "$primary" -c postgres -- psql -U postgres -d bluesky \
  -v target=2027-01-02T03:00:00Z -v "cutoff=<cutoff from step 2>" < pitr-check.sql
```
The rehearsal passes if the row counts and fingerprints match for every hour. Both sides must show 0 minutes with a wrong rollup. Production is expected to be ahead in the positions.

## 4. Delete the server (PC)
The logs disappear with the server. Copy `/tmp/pitr.log` and `/var/log/pitr-recovery.log` first.
```
terraform -chdir=infra/terraform/restore destroy   # 5 to destroy
```
Check in the EC2 console that `bluesky-stream-restore` is `terminated`. Run destroy even if the server already deleted itself after 8 hours, so that the role is removed too.

## What differs when the node is really lost
This rehearsal only brings back the database. In a real loss Kafka is gone too, so two positions must be fixed before starting the apps. This part has not been tested yet.
- **Producer cursor:** the restored cursor says how far events reached Kafka. Events the consumer had not stored by then disappeared with Kafka. Move the cursor back by comfortably more than the storage delay at that time. The primary key filters out the overlap. Beyond 36 hours, Jetstream can no longer resend events (ADR-003).
- **Consumer offsets:** offsets in the new Kafka start from 0. The old values in `consumer_offsets` do not match it, so delete them.
