# ADR-011: AWS foundation = us-east-1, per-project state bucket + S3 native locking, reuse the existing OIDC provider, plan-only CI role

[한국어](011-aws-foundation.md) · English

- Status: Accepted (2026-12-13, PR #3)

## Decision
- **Account and region:** the same AWS account as gh-archive-lakehouse, `us-east-1` (same region as the Jetstream us-east host). Every resource carries `Project = bluesky-stream-platform` (provider `default_tags`).
- **State:** `infra/terraform/bootstrap/` creates a project-only bucket `bluesky-stream-tfstate-<account ID>` (versioning, SSE-S3, public access blocked, HTTPS enforced, `prevent_destroy`). `main/` uses the S3 backend with `use_lockfile` (Terraform 1.10+ native locking, no DynamoDB).
- **GitHub OIDC:** an account can hold only one provider, and gh-archive-lakehouse already created it. This project **only reads** it through a `data` source and creates just the role `bluesky-stream-ci`, trusted only for this repository's `main` pushes and `pull_request`s.
- **CI permissions:** the CI role has only the read permissions `terraform plan` needs. Plan runs with `-lock=false`. A human runs `apply` from a laptop.
- **Access:** no SSH port on EC2; access only through SSM Session Manager (Phase 2).

## Options considered
| Option | Pros | Why rejected |
|---|---|---|
| Share the gh-archive state bucket (different key) | One fewer bucket | A mistake in one project (policy change, deletion) reaches the other project's state |
| Create a new OIDC provider here | Self-contained | Only one provider per URL per account; the apply would fail |
| Import the provider into this state | Clear ownership | Two states would manage one resource; a destroy on one side breaks the other |
| DynamoDB locking | Older, well documented | Terraform 1.10+ has native S3 locking; no table needed |
| CI runs apply too | Automation | Commands that cost money are run by a human (CLAUDE.md §8) |
| Long-lived access keys | Easy setup | Leak risk. OIDC gives 1-hour temporary credentials |

## Rationale
1. The same structure (its ADR-020) ran without problems in gh-archive-lakehouse, and the reviewer already understands it.
2. Prefixing bucket, role and budget names with `bluesky-stream` keeps a clear boundary inside the shared account.

## Costs
- The OIDC provider is owned by gh-archive-lakehouse's state. Deleting it while cleaning up that project would stop this project's CI. If that happens, write an ADR to move the provider into this state.
- The Budgets tag filter only works once the `Project` cost allocation tag is active in Billing (a human checks once).

## Conditions for revisiting
- Cleaning up gh-archive-lakehouse resources
- Moving to per-project accounts with AWS Organizations
