# Runbook: causing faults in production

[한국어](chaos-production.md) · English

Cause a fault on the production server on purpose, and measure whether it recovers by itself and whether anything is lost (ADR-017). **Get the repository owner's approval every time, and run only one at a time.**

| Scenario | What it does | Expected effect |
|---|---|---|
| `producer` | Kills the producer | Ingestion stops for a few seconds |
| `consumer` | Kills the consumer | Storing stops for a little over 10 seconds |
| `kafka` | Deletes the Kafka pod (the disk stays) | Storing stops for a few seconds to tens of seconds |
| `jetstream` | Blocks the Jetstream connection for 5 minutes | Ingestion stops for a little over 5 minutes. Alert emails may arrive |

The script refuses the other scenarios, because they can lose production data or have already been measured.

## 1. Check that it is safe to start
- No deployment or other experiment is running. Also avoid the daily partition cleanup at 00:07 UTC (09:07 KST).
- Grafana shows the connection as up, the last event is a few seconds old, and no alert is firing.
- On the node, `available` in `free -m` is at least 700 MB. The recorder uses up to 512 MB.

## 2. Run it (production node)
Connect with EC2 console → node → **Connect** → **Session Manager**. Replace `producer` with the scenario you want.
```
cd /tmp && rm -rf chaos-run && git clone --depth 1 https://github.com/jiminRolandSong/bluesky-stream-platform.git chaos-run && cd chaos-run
sudo RUNTIME=k3s nohup bash chaos/inject.sh producer > /tmp/chaos-producer.log 2>&1 &
tail -f /tmp/chaos-producer.log
```
The experiment continues if the connection drops. `jetstream` takes a little over 7 minutes, the others a little over 2.

## 3. Read the result
It passed if the last line is `OK`. In the `shadow_report` line, `lost`, `rollup_minutes_wrong` and `new_ingest_gaps` must all be 0. If it fails, keep the log and record it in `docs/results/`.

## 4. Undo it midway
- **To bring ingestion back at once during `jetstream`:** recreate the producer. The block applies only to the old pod's IP, so the new pod is not blocked.
  ```
  sudo k3s kubectl -n bluesky rollout restart deploy/producer
  ```
- **If the script was killed:** the block rules and the recorder may be left behind. If the first command shows `DROP`, delete that line by its number. The numbers change after each deletion, so check again each time.
  ```
  sudo iptables -t mangle -L FORWARD -n --line-numbers | grep 'DROP.*443'
  sudo iptables -t mangle -D FORWARD <number>
  sudo k3s kubectl -n bluesky delete pod/chaos-shadow configmap/chaos-shadow --ignore-not-found
  ```
- If storing does not come back within 10 minutes, follow "Loading stopped" in the [alert runbook](alerts.en.md).
