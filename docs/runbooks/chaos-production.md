# 런북: 운영에서 장애 내 보기

한국어 · [English](chaos-production.en.md)

운영 서버에 일부러 장애를 내고, 저절로 복구되는지와 유실이 있는지 잰다(ADR-017). **할 때마다 저장소 소유자의 승인을 받고, 한 번에 하나만 한다.**

| 시나리오 | 하는 일 | 예상되는 영향 |
|---|---|---|
| `producer` | producer를 강제로 끈다 | 수집이 몇 초 멈춘다 |
| `consumer` | consumer를 강제로 끈다 | 저장이 10초 남짓 멈춘다 |
| `kafka` | Kafka 파드를 지운다 (디스크는 그대로) | 저장이 몇 초에서 몇십 초 멈춘다 |
| `jetstream` | Jetstream 연결을 5분 동안 막는다 | 수집이 5분 남짓 멈춘다. 알림 메일이 올 수 있다 |

나머지 시나리오는 운영 데이터를 잃을 수 있거나 이미 쟀으므로 스크립트가 거절한다.

## 1. 해도 되는지 보기
- 배포 중이거나 다른 실험 중이 아니다. 매일 00:07 UTC(09:07 KST)의 파티션 정리 시간도 피한다.
- Grafana에서 연결이 켜져 있고, 마지막 이벤트가 몇 초 전이고, 울리는 알림이 없다.
- 노드에서 `free -m`의 `available`이 700MB 이상이다. 기록기가 최대 512MB를 쓴다.

## 2. 실행 (운영 노드)
EC2 콘솔 → 노드 → **연결** → **Session Manager**로 접속한다. `producer`를 원하는 시나리오로 바꾼다.
```
cd /tmp && rm -rf chaos-run && git clone --depth 1 https://github.com/jiminRolandSong/bluesky-stream-platform.git chaos-run && cd chaos-run
sudo RUNTIME=k3s nohup bash chaos/inject.sh producer > /tmp/chaos-producer.log 2>&1 &
tail -f /tmp/chaos-producer.log
```
접속이 끊겨도 실험은 계속된다. `jetstream`은 7분 남짓, 나머지는 2분 남짓 걸린다.

## 3. 결과 보기
마지막 줄이 `OK`면 합격이다. `shadow_report` 줄에서 `lost`, `rollup_minutes_wrong`, `new_ingest_gaps`가 모두 0이어야 한다. 실패해도 로그를 지우지 않고 `docs/results/`에 남긴다.

## 4. 중간에 되돌리기
- **`jetstream`에서 수집을 바로 되살려야 할 때:** producer를 다시 만든다. 차단은 옛 파드의 IP에만 걸려 있어서 새 파드는 막히지 않는다.
  ```
  sudo k3s kubectl -n bluesky rollout restart deploy/producer
  ```
- **스크립트가 강제로 죽었을 때:** 차단 규칙과 기록기가 남을 수 있다. 첫 명령에 `DROP`이 나오면 그 줄의 번호로 지운다. 번호는 지울 때마다 바뀌므로 하나씩 다시 본다.
  ```
  sudo iptables -t mangle -L FORWARD -n --line-numbers | grep 'DROP.*443'
  sudo iptables -t mangle -D FORWARD <번호>
  sudo k3s kubectl -n bluesky delete pod/chaos-shadow configmap/chaos-shadow --ignore-not-found
  ```
- 저장이 10분 안에 돌아오지 않으면 [알림 대응 런북](alerts.md)의 "저장이 멈춤"을 따른다.
