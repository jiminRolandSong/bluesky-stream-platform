# Runbook: create and rotate the Grafana Cloud token

[한국어](grafana-token.md) · English

The OTel Collector needs a Grafana Cloud token to send metrics. The token is never put in the repository, GitHub Secrets, or chat. It lives only in the Kubernetes Secret `grafana-otlp` on the node.

## When
- Connecting for the first time
- The token leaked or expired (`401` in the Collector log)

## 1. Create the token (Grafana Cloud)
1. Sign in at [grafana.com](https://grafana.com/auth/sign-in/) and click **Configure** on the stack's **OpenTelemetry** tile.
2. Note the **OTLP endpoint** and the **Instance ID**.
3. Create a token with only the `metrics:write` permission. The token cannot be shown again after you close the page.

## 2. Put it on the node
1. AWS console (us-east-1) → EC2 → `bluesky-stream-node` → **Connect** → **Session Manager**.
2. Run this and paste the three values in turn. The token is not shown on screen.
   ```
   sudo bash /var/lib/bluesky-deploy/current/deploy/k8s/otel/create-secret.sh
   ```
3. The script checks the token first and changes nothing if it is wrong.

## 3. Check
After about 2 minutes, query `jetstream_connected` in Grafana **Explore**. A value of 1 means it works.
If nothing shows up, run `sudo k3s kubectl -n bluesky logs deploy/otel-collector --tail=50` on the node.

## Rotating
Create a new token, run step 2 again, confirm with step 3, then delete the old token in Grafana.
