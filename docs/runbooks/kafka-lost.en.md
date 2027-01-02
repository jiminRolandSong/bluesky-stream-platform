# Runbook: all Kafka data is lost

[한국어](kafka-lost.md) · English

Use this when Kafka has to be rebuilt on an empty disk because its disk broke or the node was lost. If only the pod died, it comes back by itself and this runbook is not needed.

**Why you can't just start it again:** the producer's cursor says how far events reached Kafka. Events the consumer had not stored yet existed only in Kafka. Starting the apps as they are loses those events. The cursor has to go back to before the last stored event so that they are received again.

**Time limit:** finish within 36 hours of the moment storing stopped. Jetstream cannot resend anything older, and that range is recorded in `ingest_gaps` (ADR-003).

Keep the order. Run everything on the production node. Step 2 cannot be undone.

**If you already started them:** the consumer notices and writes a row with `new_floor` 0 to `ingest_gaps` for each partition (alert "Data loss"). If the new Kafka had already collected more messages than the old offsets, there is no row. Do not use step 3 as it is, because the "last stored" time it relies on has already moved on. Stop the apps with step 1, change `ingest_cursor` by hand to the `source_seq` of an event stored more than 10 minutes before storing stopped (the last `inserted_at` before `detected_at`), and go to step 4. The offsets already match the new Kafka, so do not delete them. This case has not been tested.

## 1. Stop the apps
```
alias kb='sudo k3s kubectl -n bluesky'
kb scale deploy/producer deploy/consumer --replicas=0
kb wait --for=delete pod -l 'app in (producer,consumer)' --timeout=120s
```
The producer saves its cursor once more as it exits. If you change the cursor before the pod is gone, it is overwritten.

## 2. Create an empty Kafka
Skip this if the node is new and Kafka is already empty. **This deletes every message left on the disk.** First make sure there is really no way to bring Kafka back.
```
kb scale statefulset/kafka --replicas=0
kb wait --for=delete pod/kafka-0 --timeout=120s
kb delete pvc data-kafka-0
kb scale statefulset/kafka --replicas=1
kb rollout status statefulset/kafka --timeout=600s
kb delete job kafka-topics
kb apply -f https://raw.githubusercontent.com/jiminRolandSong/bluesky-stream-platform/main/deploy/k8s/kafka/topics-job.yaml
kb wait --for=condition=complete job/kafka-topics --timeout=300s
```

## 3. Move the cursor back
```
curl -sfLO https://raw.githubusercontent.com/jiminRolandSong/bluesky-stream-platform/main/db/recover-kafka-lost.sql
primary=$(kb get pod -l cnpg.io/cluster=pg,cnpg.io/instanceRole=primary -o name)
kb exec -i $primary -c postgres -- psql -U postgres -d bluesky -v ON_ERROR_STOP=1 < recover-kafka-lost.sql
```
This moves the cursor to an event stored 10 minutes before storing stopped, and deletes the old offsets. The primary key filters out the overlap. You should see `UPDATE 1` and `COMMIT`. It reads all of `post_events`, so it can take a few minutes in production.

The error `null value in column "cursor_seq"` means that no event was stored in those 10 minutes. Nothing was changed. Increase `10 minutes` in the SQL and run it again.

## 4. Start the apps and check
```
kb scale deploy/producer deploy/consumer --replicas=1
kb logs deploy/producer --tail=20
```
In Grafana, check that **Consumer lag** falls and that the last event time catches up with the present. A large backlog is received at no more than 500 events per second (ADR-007).

## What cannot be brought back
`jetstream.dlq` is lost too. Messages that went to the DLQ before the point the cursor moved back to are gone.

## When the node is lost as well
Restore the database from the S3 backup first ([runbook](pitr-rehearsal.en.md)). The restored database contains the cursor and the offsets of the same moment, so run step 3 as it is before starting the apps. The database restore and this procedure have each been tested, but never one after the other on a new node.
