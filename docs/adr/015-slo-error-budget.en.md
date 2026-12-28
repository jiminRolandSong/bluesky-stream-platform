# ADR-015: SLOs = 97% freshness, 97% ingestion, zero loss (28 days), with burn-rate email alerts

[한국어](015-slo-error-budget.md) · English

- Status: Accepted (2026-12-25, target numbers decided by Jimin in chat; confirmed by merging this PR)

## Decision

**Targets (rolling 28 days)**

| SLO | How it is measured | Target |
|---|---|---|
| Freshness | Share of newly stored posts where `DB commit time - Jetstream event time` is 30 seconds or less | 97% |
| Ingestion | Minutes with at least 1 message stored in Kafka ÷ every minute in 28 days (40,320) | 97% |
| Loss | New ranges recorded in `ingest_gaps` | 0 |

- **The ingestion denominator is always 40,320 minutes.** Minutes with no metrics because the node is off count as failures. So does time stopped by the cost cap (ADR-010).
- **The error budget is 3%.** For ingestion that is about 20 hours 10 minutes in 28 days.
- **When the budget is spent,** new feature PRs stop and the cause that used the most budget is fixed first. Any loss, even one, gets its cause written up in `docs/results/`.

**Email alerts**

| Alert | Condition | Meaning |
|---|---|---|
| Fast burn | Failure rate above 43.2% in both the 1-hour and 5-minute windows (burn rate 14.4) | About 2% of the 28-day budget used in 1 hour |
| Slow burn | Failure rate above 18% in both the 6-hour and 30-minute windows (burn rate 6) | About 5% used in 6 hours |
| Loss | `ingest_gaps` grows by even one record | It cannot be undone, so alert at once |
| Loading stopped | The last committed event is older than 20 minutes | When storing stops there are no new posts, so the freshness ratio cannot be computed. This closes that hole |
| Metrics missing | No metrics for 20 minutes | The node or the Collector did not come back |

- The burn alerts apply to freshness and ingestion separately. The short window is there so the alert clears soon after the problem ends.
- 20 minutes is longer than the longest Spot interruption so far (about 16 minutes).

**Keeping the 28-day value:** Grafana Cloud Free keeps metrics for only 14 days. So once a week the good count and total count of each SLO are written to `docs/results/`, and four weeks are summed to get the 28-day ratio. Ratios are never averaged. Alerts use windows of at most 6 hours, so they are not affected.

## Options considered
| Option | Strength | Why not |
|---|---|---|
| **97%** | Achievable at the current interruption rate, and still catches a failure like the first 72 hours | Chosen |
| 99.5% (original plan) | Stricter | The 28-day budget is only about 3 hours 20 minutes. At the current interruption rate the node would be down about 11 hours in 28 days, so it fails from the start. A target that always fails cannot guide decisions |
| 99.5% + On-Demand server | No Spot interruptions | About $31 a month, over the $25 cap (ADR-010) |
| Exclude Spot interruptions from the calculation | Better-looking numbers | The data really was late, and that is not hidden |
| Judge freshness by p95 per minute | The original plan's method | Counts a minute with 1 post the same as one with 3,000. A share of posts reads more directly, and weekly values can be summed |
| Also make consumer lag and replication delay SLOs | More coverage | Growing lag shows up in freshness right away, so it overlaps. Replication delay is not visible to whoever uses the data. Both go on the dashboard |
| Alert on a single fixed value (for example, lag of 10,000) | Simple | Fires on every short interruption, or misses slow decline |

## Rationale
1. **Measured.** In the first 26 hours 40 minutes or so of the second 72-hour run, 7 interruptions stopped the node for about 26 minutes (about 1.6%). 97% leaves room for interruptions and for catching up afterwards.
2. **It still rejects a bad run.** In the first 72 hours, node downtime alone was 4.3% and data was stored about 10% of the time. That is a clear failure at 97% too ([results](../results/2026-12-23-phase2-72h.en.md)).
3. **One interruption does not fire it.** Fast burn needs about 26 failed minutes in an hour. The longest interruption so far was about 16 minutes. Freshness may fire sooner when the backlog after an interruption is stored late all at once, so this will be checked against measurements.
4. The burn rates 14.4 and 6, and the pairing of long and short windows, follow the [Google SRE Workbook](https://sre.google/workbook/alerting-on-slos/).

## Costs
- 97% is a low target. It is the result of a single Spot node and a $25 monthly cap, and the README will say so.
- Someone has to record the values every week. If it slips past 2 weeks, that week's values are gone.
- The second run used as evidence covers little more than a day. The interruption rate can change.

## Revisit when
- Two weeks of metrics are in (expected January 2027). Adjust the targets and the 20-minute threshold to the measurements
- 28 days in a row above 99%, or the budget is spent twice in a row
- Spot is replaced by On-Demand, or nodes are added (ADR-010)

## Corrections
- 2026-12-27: alerts and the dashboard are created with Terraform (`infra/terraform/grafana/`). This applies the rule that cloud resources are created only with Terraform (CLAUDE.md §8) to Grafana as well. A person creates the Grafana token used for apply each time, with a short expiry, and does not store it. CI therefore only runs validate, not plan.
- 2026-12-27: the "loading stopped" alert is titled "저장이 멈춤" (saving stopped) in the email subject. The condition is unchanged.
- 2026-12-28: added a **disk low** alert, which fires when a node disk (data or OS) is more than 88% full. The SLO metrics only get worse after a full disk has already stopped storage, so they give no early warning. 88% is above the highest usage expected just before a partition is dropped (estimated at about 84%) and will be adjusted to measurements.
