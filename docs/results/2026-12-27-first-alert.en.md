# The first burn-rate alert (2026-12-27)

[한국어](2026-12-27-first-alert.md)

**Result: about a minute after the alerts were turned on, "freshness budget burning slowly" fired because of a real delay.** It was not a staged failure.

## Timeline (UTC)

| Time | Event |
|---|---|
| 11:24 | PR #43 merged. The producer now takes short bursts at full speed |
| 11:33 | The alert condition starts being met (alerts not yet turned on) |
| 11:37 | The 7 alert rules applied with Terraform |
| 11:38:10 | First evaluation: "freshness budget burning slowly" fires. The other 6 are normal |
| 11:39:04 | The firing email (`[FIRING:1]`) reaches the inbox |
| 11:41 | Last minute in which the condition is met |
| 11:44:04 | The resolved email (`[RESOLVED]`) arrives |
| 11:53 | PR #45 merged (the consumer writes in bulk) |
| 12:06 | All 7 rules confirmed normal |

- Condition: more than 18% of new posts took over 30 seconds to be stored, in both the last 6 hours and the last 30 minutes. From 11:33 to 11:41 the 30-minute value was 19.0 to 20.1%.
- The email arrived within about a minute of the rule firing. Both emails were found in the inbox, not in spam.

## Cause
1. **6-hour value:** until 07:00 that day the pipeline was catching up after the [ingestion outage](2026-12-27-ingest-outage.en.md). The value was 55.8% at 11:38.
2. **30-minute value:** every short burst of events caused a delay. After PR #43 the producer kept up, but the consumer fell behind instead. In the bursts at 11:32 and 11:39, storage was up to 48 seconds late.

## After the fix
- The alert cleared **before** PR #45 was deployed. It cleared because the bursts made up less of the 30-minute window, not because of the fix.
- PR #45 stopped it from recurring. In the hour after the deploy there were five bursts of 900 to 1,114 events per second (2-minute average), and the delay, sampled every minute, peaked at 9.8 seconds.
- Over the 24 hours to 12:00 on 12-28, freshness was 99.87%, ingestion 99.79%, and recorded loss 0.

## Lessons
- Because the short 30-minute window is part of the condition, the alert cleared soon after the problem passed. The 6-hour value alone would have kept it firing for hours.
- The alert exposed the consumer bottleneck at once. The day before, with no alerts, the outage went unnoticed for more than 9 hours.
