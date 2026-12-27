# ADR-010: Compute = single-node k3s on EC2 t4g.medium Spot (cheapest AZ), cost cap = Budgets alerts + EC2 stop action

[한국어](010-compute-cost-cap.md) · English

- Status: Accepted (2026-12-13, PR #3)

## Decision
- **Instance:** EC2 t4g.medium (2 vCPU, 4GB, Graviton) **Spot**. The Spot request is persistent, with interruption behaviour **stop** (not terminate) so the disks survive.
- **AZ:** right before the Phase 2 apply, pick the AZ with the cheapest Spot price and pin the subnet there. As of 2026-12-12: us-east-1d $0.0163, 1c $0.0173 per hour.
- **Disks:** separate root EBS and a **data EBS (gp3 70GB)**. PostgreSQL and Kafka data live on the data volume.
- **K8s distribution:** single-node k3s. The bundled Traefik is disabled; the local-path provisioner uses the data volume.
- **Cost cap ($25/month):** Budgets `bluesky-stream-monthly` counts only costs tagged `Project`. Alerts at forecast $12, actual $20 and actual $25. **At actual $25 a Budgets action stops the EC2 instance** automatically (added in Phase 2, when the instance exists). Stopped time is recorded as an SLO violation.

## Monthly cost (us-east-1, 730 hours, prices as of 2026-12-12)
| Item | Monthly |
|---|---|
| t4g.medium Spot (cheapest AZ) | about $11.9–12.6 (up to $15.4 in the priciest AZ) |
| Data EBS gp3 70GB ($0.08/GB-month) | $5.60 |
| Root EBS gp3 10GB | $0.80 |
| Public IPv4 ($0.005/hour) | $3.65 |
| S3 backups and WAL, about 10GB | about $0.30 |
| **Total** | **about $22.3–23.0** (worst $25.8) |

## Options considered
| Option | Why rejected |
|---|---|
| t4g.medium On-Demand ($0.0336/hour) | About $31 total, over the cap |
| t4g.small (2GB) | k3s + Kafka + two PostgreSQL instances don't fit |
| t4g.large Spot | About $25 total, no headroom |
| EKS | The control plane alone is $0.10/hour (about $73/month) |
| IPv6-only + egress-only gateway | Saves the $3.65 IPv4 charge, but ghcr.io has no IPv6 address, so images would have to move to ECR. Revisit if the budget gets tight |

## Rationale
1. It is the cheapest option where ADR-002's memory estimate (3.2GB) fits in 4GB.
2. Spot gives a 2-minute warning, and with stop behaviour the disks remain, so after restart the cursor and offsets recover. The interruption itself becomes a real incident record.
3. A hard cap (stopping EC2) turns "at most $25/month" from a promise into a guarantee.

## Costs
- Spot prices move. Two consecutive weeks of forecast above $25 trigger ADR-002's revisit condition.
- Hitting the cap stops ingestion for the rest of that month.

## Corrections
- 2026-12-23: the cost table left out the 10GB root EBS ($0.80/month), so it was added. The total rises by $0.80 but stays under the $25 cap, so the decision is unchanged.
- 2026-12-23: the data EBS grew from 30GB to 60GB (+$2.40/month). Database growth computed from measurements is about 6.5–11GB per day (primary + replica), so 3-day retention (ADR-009) does not fit in 30GB. The worst case, in the priciest AZ, reaches the $25 cap. EBS volumes can grow but not shrink.
- 2026-12-27: the data EBS grew from 60GB to 70GB (+$0.80/month). With 3-day retention, free space is lowest just before the 00:07 UTC partition drop. At 04:34 UTC on 12-27 there was 10.0GB free, estimated to shrink to 0.8–2.2GB just before the drop, so a single failed drop would fill the disk. The cost: the worst case, in the priciest AZ, now exceeds the $25 cap, so EC2 could stop at the end of such a month.

## Conditions for revisiting
- Spot interruptions burn the SLO budget three or more times in a month
- Phase 1 memory measurements exceed 4GB
