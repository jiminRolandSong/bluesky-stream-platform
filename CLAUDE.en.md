# CLAUDE.md: Bluesky Stream Platform

[한국어](CLAUDE.md) · English

> Rules for coding agents working in this repository.
> Decision rationale lives in `docs/adr/`. If a request conflicts with an ADR, do not proceed; tell the human where the conflict is.
> Do not implement anything that depends on an ADR in "Proposed" status. If blocked, leave a question in the PR's "Decisions needed" section and stop.

## 1. Purpose

Run a pipeline **24/7** that ingests Bluesky Jetstream events in real time through Kafka into PostgreSQL,
and prove with SLO metrics and fault-injection records that it loses **0 events and stores 0 duplicates** across disconnects, reconnects and failures.

- The focus is operations: cursor/offset design, SLOs and alerts, PostgreSQL design (partitioning, indexes, VACUUM), fault injection and recovery records.
- Out of scope: dbt, Airflow, dashboard apps, ML, complex analytical queries. Batch/lakehouse work is covered by the previous project (gh-archive-lakehouse).
- The repository owner reviews every PR and **must be able to explain the code line by line**. Prefer readable code over clever code.

## 2. Architecture (ADR-002)

```
Jetstream v2 (wss, us-east, app.bsky.feed.post)
   │  ?cursor=<stored seq>  (inclusive → the first event is always a duplicate)
   ▼
producer ── schema validation failure ──► topic: jetstream.dlq
   │  acks=all, enable.idempotence=true. Store the Jetstream cursor only after the Kafka ack
   ▼
Apache Kafka 4.x (KRaft, 1 broker)
   ▼
consumer  batch transaction: upsert → rollup → store offset → COMMIT
   ▼
CloudNativePG 1.31 + PostgreSQL 19 (primary + replica, async)
   └─ Barman Cloud plugin → S3 (PITR)
Observability: OpenTelemetry SDK + Collector → Grafana Cloud Free
Runtime: single-node k3s on one EC2 t4g.medium Spot instance (us-east-1)
```

## 3. Settled design (changing it requires a new ADR)

- The working repository is the new `bluesky-stream-platform`. The old `yelp-streaming-pipeline` is not modified; only a link is added to its README (ADR-001)
- Overall design = option D: Kafka 4.x + CloudNativePG/PostgreSQL 19 on single-node k3s, running 24/7. Monthly cost cap $25 (ADR-002)

- Jetstream v2, pinned to us-east, `seq` cursor (inclusive), 1→60-second backoff reconnects, gaps beyond 36 hours recorded in `ingest_gaps` (ADR-003)
- Ingestion scope = posts create/delete + account events recorded. Likes excluded: measured volume does not fit the disk (ADR-004)
- Message = normalized JSON envelope, standard-library validation function, failures to `jetstream.dlq` (ADR-005)
- Topics `jetstream.events` (key `uri`, 3 partitions, 24 hours) + `jetstream.dlq` (7 days), replication factor 1 (ADR-006)
- Producer cursor = smallest un-acked seq − 1, stored in the DB; consumer offset in the same DB transaction as the data (ADR-007)
- Tables = `post_events` event log with PK `(uri, rev, rev_time)` + per-minute rollup (+1 only for new rows) (ADR-008)
- RANGE partitions on `rev_time`, hourly, 3-day retention, then DROP. Rows read as 1970 go to their own partition and are DELETEd 3 days after they were stored (ADR-009)

- Compute = single-node k3s on EC2 t4g.medium Spot (cheapest AZ, stop on interruption), separate data EBS. Cap = Budgets alerts + EC2 stop action at actual $25 (Phase 2) (ADR-010)
- AWS = us-east-1, project-only state bucket + S3 native locking, GitHub OIDC provider read from gh-archive-lakehouse, plan-only CI role, humans run apply (ADR-011)
- Versions = PostgreSQL 19, CloudNativePG 1.31, Barman Cloud plugin, Apache Kafka 4.x KRaft, OpenTelemetry, Python 3.12, Terraform 1.17 (ADR-012)

- Kafka = official `apache/kafka:4.4.0` image run directly as one StatefulSet (KRaft combined mode), no operator, topics via an idempotent Job, `flush.messages=1` so acks come after fsync (ADR-013)
- Deploy = on push to main, image built on an arm64 runner goes to ECR; an OIDC deploy role (main only) applies to k3s through an SSM command. The node pulls from ECR with its instance role; no long-lived secrets, except one write-only Grafana token (ADR-014)
- SLOs (28 days) = 97% of new posts stored within 30 seconds, ingestion in 97% of all minutes, zero loss. Burn-rate email alerts, values recorded weekly in `docs/results/` (ADR-015)
- Indexes = primary key only on `post_events`. Time queries use partition pruning, account lookups use a `uri` range (ADR-016)
- Fault verification = event-by-event comparison with a separate shadow recorder, 10 CI runs + 1 production run per fault (production only for 4 faults that cannot lose data and database failover, and a person approves each run) (ADR-017)

Add later ADRs (013 onward) to this list as each is accepted in its phase.

## 4. Invariants (must never break)

1. **DB writes must be idempotent.** Processing the same message N times must give the same result as processing it once. This includes rollups.
2. **A position advances only after the next stage has surely received the data.** The Jetstream cursor is stored after the Kafka ack; the Kafka offset is stored only inside the same DB transaction.
3. The producer uses `acks=all`, `enable.idempotence=true`. The consumer uses `enable.auto.commit=false`.
4. Messages that fail schema validation are not dropped; they go to the DLQ with the original payload, the failure reason and the original position.
5. Loss is never hidden. A disconnect longer than Jetstream's 36-hour lookback is recorded in `ingest_gaps`.
6. Fault-test results are never edited or cherry-picked. Failed runs stay in `docs/results/` as they are.

## 5. Directory layout (planned)

```
producer/         Jetstream → Kafka
consumer/         Kafka → PostgreSQL
meter/            Jetstream volume and rev measurement scripts (not deployed)
db/migrations/    hand-written SQL migrations (numbered files)
deploy/k8s/       k3s/kind manifests (Kafka, CNPG Cluster, OTel Collector)
infra/terraform/  AWS. bootstrap/ (state bucket), main/ (running resources), grafana/ (alerts and dashboard), restore/ (temporary server for PITR rehearsals)
chaos/            fault injection + loss/duplicate verification scripts
loadtest/         load tests
docs/adr/         architecture decision records
docs/runbooks/    incident runbooks
docs/results/     fault and load test results (raw logs + summary tables)
```

## 6. Code rules

- Python 3.12, standard library first. When adding a dependency, give a one-line reason in the PR description.
- Do not build abstractions (base classes, plugins, decorators) before the same pattern appears three times.
- A function does one thing. Suggest splitting a file once it passes 300 lines.
- No ORM. SQL is hand-written and lives in `.sql` files or `db/migrations/`.
- Configuration comes from environment variables. Never commit secrets.
- Retry, timeout and batch-size values are named constants in one place.
- Structured (JSON) logs. Metric name prefixes are `jetstream_` and `consumer_`.
- Comments explain "why", not "what". Order-sensitive code (commit order, reconnects) must explain why.
- Checks: `ruff check`, `ruff format --check`, `pytest`, `terraform fmt -check`, `terraform validate`.

## 7. PR rules

- One PR = one Definition-of-Done item or part of one. Don't mix features and refactors. Split code over 300 lines (excluding tests and docs).
- PR descriptions follow `.github/pull_request_template.md`: what / why / DoD item / where to look / how verified / decisions needed.
- CI (lint + tests, later a kind integration test) must pass before merge.

## 8. Cost and cloud safety

- Cloud resources are created only through Terraform. No manual console changes.
- The agent **never runs commands that cost money** (`terraform apply`, load tests). It writes the commands in the PR or a message for a human to run.
- The AWS account is shared with gh-archive-lakehouse. Every resource carries the tag `Project = bluesky-stream-platform`; never modify the other project's resources.
- Monthly cap $25. Keep the Budgets alerts (forecast $12, actual $20) and the action that stops the EC2 instance at actual $25.

## 9. Documentation language

- ADRs, runbooks, result documents and this file are **written in Korean first**, with an English version under the same name as `.en.md`. README is `README.md` in English and `README.ko.md` in Korean.
- When changing one of these, **change the other language in the same PR**. Numbers must match the original.
- Add every new ADR to the list in `docs/adr/README.md`.
- ADR format: title, status (Proposed / Accepted date / Superseded), decision, options considered (table), rationale, costs, conditions for revisiting.

## 10. Phases

| Phase | Goal | Definition of Done (summary) |
|---|---|---|
| 0 | Settle design and foundation | ADR-001 to 012 accepted, Terraform state, OIDC role and Budgets alerts applied, CI |
| 1 | Ingestion pipeline (kind in CI) | cursor/offset ordering, reconnects, DLQ, process-same-batch-twice test, memory measured |
| 2 | Always-on cloud | Terraform EC2 and k3s, SSM access, OIDC deploys, one backup, 72 hours with automatic recovery from interruptions and zero loss, EC2 stop action |
| 3 | Observability and SLOs | OTel metrics, consumer lag, dashboards, SLO doc, a burn-rate alert actually fired |
| 4 | Deeper DB design | partition automation and retention, pruning verified, index rationale, COPY vs executemany, REPACK |
| 5 | HA and PITR | automatic failover, PITR rehearsal, RPO/RTO measured |
| 6 | Fault injection | 11 scenarios repeated, loss/duplicate table, failed runs recorded, runbooks |
| 7 | Load and wrap-up | max throughput and latency measured, README in Korean and English, measured cost |
