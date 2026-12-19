# ADR-013: Kafka deployment = the official `apache/kafka` image run directly as a StatefulSet (no operator)

[한국어](013-kafka-on-k8s-official-image.md) · English

- Status: Accepted (2026-12-19, decided by Jimin in chat; confirmed by merging this PR)

## Decision
- **Image:** the official Apache Kafka JVM image `apache/kafka:4.4.0` (released 2026-10-22, amd64 and arm64). The tag is pinned to the patch version.
- **Workload:** one StatefulSet, 1 replica. KRaft **combined mode** (`process.roles=broker,controller`, `node.id=1`): one process is both broker and controller.
- **Storage:** one PVC (5Gi). Production (k3s) uses the local-path provisioner on the data EBS volume; CI (kind) uses kind's default StorageClass.
- **Memory:** heap `-Xms512m -Xmx512m`, container request and limit 1Gi. This matches Kafka's 1.0GB share in ADR-002. Measured in Phase 1.
- **Listeners:** two plaintext listeners used only inside the cluster: `9092` for clients, `9093` for the controller. Nothing is exposed outside the cluster (no NodePort Service or Ingress).
- **Broker settings:** `auto.create.topics.enable=false`, `default.replication.factor=1`, `min.insync.replicas=1`, `offsets.topic.replication.factor=1`, `transaction.state.log.replication.factor=1`.
- **Disk sync (durability):** both topics get `flush.messages=1`. The broker fsyncs a message to disk before it acks (reason 3 below).
- **Topic creation:** a K8s Job in the manifests creates the two ADR-006 topics with `kafka-topics.sh --create --if-not-exists`, then re-applies retention and sync settings with `kafka-configs.sh --alter` every time. Running it again gives the same result.
- **The same manifests run in CI (kind) and production (k3s).** Only environment-bound values, such as the StorageClass name, differ.

## Options considered
| Option | Pros | Why rejected |
|---|---|---|
| A. Strimzi operator | Industry standard for Kafka on K8s (CNCF). Topics managed as `KafkaTopic` YAML, ordered rolling upgrades | The operator and topic operator are JVMs, adding about 0.4–0.6GB (ADR-002's 3.2GB estimate moves near 3.7GB on a 4GB node). The real Kafka settings are hidden inside the operator, so they are hard to explain line by line. The latest release, 1.3.0, supports Kafka up to 4.3.x (not 4.4) |
| **B. Official image directly (StatefulSet)** | Uses only Kafka's own memory. Every setting is visible in YAML. Latest Kafka 4.4 right away. Hands-on with internals such as KRaft storage formatting and listeners | Chosen |
| C. Bitnami Helm chart | Many options and examples | After the 2025 Bitnami catalog change, free version-pinned images are no longer available |
| D. `apache/kafka-native` (GraalVM) | Fast start, small memory | The official docs call it "experimental, not for production" |
| E. Redpanda | Light, no JVM | ADR-012 chose Apache Kafka. Compared again only if memory runs short |

## Reasons
1. **Memory.** k3s, Kafka, CNPG, two PostgreSQL instances and the OTel Collector share a 4GB node. This is the place with the least room for one more operator JVM.
2. **Explainability.** CLAUDE.md §1 requires the reviewer to explain the code line by line. With B, every setting Kafka receives is in the manifest. Experience running an operator already comes from CloudNativePG, so nothing is duplicated.
3. **Ack after fsync.** With replication factor 1, an acked message has one copy: the broker's disk. Kafka's default writes to the OS page cache and acks immediately, so a sudden node power-off can lose acked messages. Because the producer cursor advances after the ack (ADR-007), Jetstream will not resend those messages either: a **silent loss**. With `flush.messages=1` the message is on disk before the ack, which keeps invariant 2 (advance only after the next stage has surely received it). Post events arrive at tens per second, so the fsync cost should be affordable; it is measured in the Phase 7 load test.
4. **Idempotent topic Job.** Invariant 1 is a rule for DB writes, but deployment follows the same idea. `--if-not-exists` alone does not change the settings of an existing topic, so `--alter` runs every time to converge on the declared settings.

## Costs
- **Upgrades are manual.** Changing the image tag stops the single broker for a few minutes. The producer stops reading Jetstream when its buffer fills (ADR-007) and resumes from the cursor, so nothing is lost. Raising the KRaft `metadata.version` (`kafka-features.sh upgrade`) is also manual and goes into a runbook.
- **No authentication or encryption.** Listeners are plaintext; protection is that nothing is exposed outside the cluster. This assumes one node with no other workloads.
- **fsync cost.** Throughput may drop. Revisit if the load-test ceiling comes close to the ingestion rate.
- **No Strimzi on the résumé.** In exchange, there is hands-on experience with KRaft and broker settings.

## Revisit when
- The cluster grows to two or more nodes with multiple brokers (reconsider Strimzi)
- Kafka upgrades or config changes become frequent enough that manual steps cause incidents
- Phase 1 measurement shows Kafka above 1GB of memory (together with ADR-012's Redpanda comparison)
- `flush.messages=1` pushes the throughput ceiling below three times the normal ingestion rate
