# 런북: Grafana Cloud 토큰 만들기와 교체

한국어 · [English](grafana-token.en.md)

OTel Collector가 지표를 보내려면 Grafana Cloud 토큰이 필요하다. 토큰은 저장소, GitHub Secrets, 채팅에 두지 않고 노드의 Kubernetes Secret `grafana-otlp`에만 둔다.

## 언제
- 처음 연결할 때
- 토큰이 새어 나갔거나 만료됐을 때 (Collector 로그에 `401`)

## 1. 토큰 만들기 (Grafana Cloud)
1. [grafana.com](https://grafana.com/auth/sign-in/)에 로그인하고 스택의 **OpenTelemetry** 타일에서 **Configure**를 누른다.
2. **OTLP endpoint**와 **Instance ID**를 적어 둔다.
3. 토큰을 만든다. 권한은 `metrics:write`만 고른다. 화면을 닫으면 토큰을 다시 볼 수 없다.

## 2. 노드에 넣기
1. AWS 콘솔(us-east-1) → EC2 → `bluesky-stream-node` → **연결** → **Session Manager**로 접속한다.
2. 실행하고 세 값을 차례로 붙여넣는다. 토큰은 화면에 보이지 않는다.
   ```
   sudo bash /var/lib/bluesky-deploy/current/deploy/k8s/otel/create-secret.sh
   ```
3. 스크립트는 토큰이 맞는지 먼저 확인하고, 틀리면 아무것도 바꾸지 않는다.

## 3. 확인
2분쯤 뒤 Grafana의 **Explore**에서 `jetstream_connected`를 조회한다. 값이 1이면 된다.
안 나오면 노드에서 `sudo k3s kubectl -n bluesky logs deploy/otel-collector --tail=50`을 본다.

## 교체할 때
새 토큰을 만들어 2번을 다시 실행하고, 3번을 확인한 뒤 Grafana에서 옛 토큰을 지운다.
