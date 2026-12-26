# ADR-014: App deployment = GitHub Actions sends an SSM command through an OIDC deploy role to apply to k3s; images in ECR

[한국어](014-deploy-actions-ssm-ecr.md) · English

- Status: Accepted (2026-12-20, decided by Jimin in chat; confirmed by merging this PR)

## Decision
- **Image build:** on every push to `main`, build the image on a GitHub-hosted arm64 runner (`ubuntu-24.04-arm`, available to private repositories since 2026-01). The node is Graviton (arm64), so the image is built on the same architecture without QEMU emulation.
- **Registry:** ECR repository `bluesky-stream-app` in the same account. Tags are git commit SHAs and cannot be overwritten (immutable). A lifecycle rule keeps only the latest 10.
- **Image pulls on the node:** the instance role gets read access to that repository only. k3s's kubelet image credential provider feature is wired to `ecr-credential-provider` (from the Kubernetes cloud-provider-aws project), so the kubelet gets a short-lived token through the instance role on every pull. No registry secret is stored in the cluster.
- **Deploy role:** a new IAM role `bluesky-stream-deploy`. It can only be assumed through GitHub OIDC, and the trust condition is this repository's `main` branch only (push and manual runs). Pull requests cannot assume it. Permissions: (1) push images to `bluesky-stream-app`, (2) write to the deploy bundle bucket, (3) run this project's SSM document only on instances tagged `Project=bluesky-stream-platform`, (4) read command results.
- **Deploy flow:** the workflow builds a deploy bundle (tar: the `deploy/k8s` manifests, `db/migrations`, a deploy script that runs on the node, image tag = commit SHA) and uploads it to the S3 deploy bucket `bluesky-stream-deploy-<account ID>`. It then runs an SSM document created by Terraform: the node's SSM agent downloads the bundle with the instance role, and the deploy script runs `k3s kubectl apply` in the same order as Phase 1 CI (operators → Kafka and PostgreSQL → migrations → producer and consumer, with `rollout status`/`wait` after each step). The workflow reads the command result and fails if the command failed.
- **Operators:** the CloudNativePG operator and the Barman Cloud plugin go through the same flow as k3s's built-in HelmChart resources (YAML). No helm CLI is installed on the node.
- **Unchanged:** the CI role from ADR-011 (`bluesky-stream-ci`) stays plan-only and read-only, and Terraform apply is still run by a person. This role only changes app manifests.

## Options considered
| Option | Pros | Why rejected |
|---|---|---|
| **A. Actions → OIDC deploy role → SSM command** | Zero extra memory in the cluster. No long-lived secrets. Meets the "OIDC deploy" exit criterion as written | Chosen |
| B. Flux inside the cluster (GitOps) | Repository and cluster state reconcile automatically. Common in industry | Adds about 150MB of controllers on a 4GB node (Phase 1 measured the node at about 1.55GiB). The repository is private, so a read deploy key must live in the cluster |
| C. Argo CD | State visible in a UI | Heavier than B (hundreds of MB); dashboard apps are out of scope (CLAUDE.md §1) |
| D. A person deploys with a script | Simplest | Does not meet the "OIDC deploy" exit criterion |
| ghcr.io images | Managed in one place with GitHub | Pulling a private package from the cluster needs a long-lived personal access token. ghcr.io has no IPv6, which also blocks ADR-010's IPv6 alternative |
| Deploy over SSH | Familiar | ADR-011 opens no inbound ports |

## Rationale
1. **Memory.** Kafka, two PostgreSQL instances and the OTel Collector share a 4GB node. A deploy method with nothing resident leaves the most headroom.
2. **No secrets.** GitHub → AWS uses 1-hour OIDC credentials; node → ECR and S3 uses instance-role credentials. No long-lived token exists in the repository or the cluster.
3. **Explainability.** A deploy is one shell script, "upload bundle → download → apply and wait in order", which a reviewer can follow line by line.

## Costs
- The deploy role can run SSM commands (a root shell) on the node. The trust condition is narrowed to the `main` branch, and the role can run only this project's one SSM document.
- apply does not delete removed resources (no prune). When removing a resource, the delete command is written in the PR.
- Deploy logs live in SSM command results, one step further away than `kubectl` output.
- ECR storage cost (about 60MB × 10 images, under $0.10 a month).

## Revisit when
- There are two or more nodes, or free node memory grows to 1GB or more (reconsider Flux)
- Deploys fail several times a week and debugging through SSM becomes the bottleneck

## Corrections
- **2026-12-26 (decided by Jimin):** one exception to "No long-lived token exists in the cluster" in rationale 2. Grafana Cloud does not accept metrics without a token, so the token used by the OTel Collector is kept in the Kubernetes Secret `grafana-otlp` on the node.
  - The token has only the `metrics:write` permission. If it leaks, it cannot read Grafana data or reach AWS. It could be used to send fake metrics.
  - A person enters it directly on the node. It never goes into the repository, GitHub Secrets, or the deploy bundle. The [runbook](../runbooks/grafana-token.en.md) covers entering and rotating it.
  - Costs: anyone with admin access to the node can read the token, and it must be entered again if the data disk is recreated.
  - AWS Parameter Store would keep the original in AWS, but it needs extra node permissions and fetching code, and a copy would still end up in the cluster, so it was not chosen. Revisit if there is more than one token.
