# infra/terraform

한국어 원본. 사람이 노트북에서 실행한다 (CLAUDE.md §8). 에이전트는 apply하지 않는다.

| 루트 | 무엇 | state |
|---|---|---|
| `bootstrap/` | state 버킷 `bluesky-stream-tfstate-<계정 ID>` | 로컬 (한 번만 apply) |
| `main/` | GitHub OIDC 역할 `bluesky-stream-ci`, Budgets `bluesky-stream-monthly`, 전용 VPC, EC2 Spot k3s 노드 + 데이터 EBS | S3 + 네이티브 잠금 |
| `grafana/` | Grafana Cloud의 알림 8개, 메일 수신자, 대시보드와 공개 링크 (ADR-015) | S3 + 네이티브 잠금 |
| `restore/` | PITR 리허설용 임시 서버. 쓸 때만 apply하고 끝나면 destroy한다 ([런북](../../docs/runbooks/pitr-rehearsal.md)) | S3 + 네이티브 잠금 |

## 처음 한 번

0. Billing 콘솔 → Cost allocation tags에서 `Project` 태그가 **Active**인지 확인한다. 아니면 활성화한다(반영까지 최대 24시간). Budgets가 이 태그로 이 프로젝트 비용만 센다.
1. bootstrap
   ```
   terraform -chdir=infra/terraform/bootstrap init
   terraform -chdir=infra/terraform/bootstrap apply
   ```
2. main
   ```
   cp infra/terraform/main/backend.hcl.example infra/terraform/main/backend.hcl        # 계정 ID 채우기
   cp infra/terraform/main/terraform.tfvars.example infra/terraform/main/terraform.tfvars  # 메일 채우기
   terraform -chdir=infra/terraform/main init -backend-config=backend.hcl
   terraform -chdir=infra/terraform/main plan
   terraform -chdir=infra/terraform/main apply
   ```
3. 콘솔에서 알림 3개(예상 $12, 실제 $20, 실제 $25)가 보이는지 확인한다. 이메일 수신자는 SNS가 아니라 Budgets가 직접 보내므로 구독 확인 메일은 오지 않는다. 메일은 임계값에 닿을 때만 온다.
4. GitHub 저장소 설정 → Secrets and variables → Actions의 **Repository** 탭(Environment 아님)에 Secrets `AWS_ACCOUNT_ID`, `BUDGET_EMAIL`과 Variable `TF_PLAN_ENABLED=true`를 넣는다. 다음 PR부터 CI가 plan을 돌린다.

## Phase 2: k3s 노드 (ADR-010)

1. **AZ 고르기.** apply 직전에 t4g.medium Spot이 가장 싼 AZ를 본다.
   ```
   aws ec2 describe-spot-price-history --region us-east-1 --instance-types t4g.medium \
     --product-descriptions Linux/UNIX --start-time $(date -u +%Y-%m-%dT%H:%M:%S) \
     --query 'SpotPriceHistory[].[AvailabilityZone,SpotPrice]' --output table
   ```
   기본값 `us-east-1d`와 다르면 `terraform.tfvars`에 `availability_zone = "us-east-1x"`를 넣는다.
   AZ를 바꾸면 서브넷과 데이터 볼륨이 새로 만들어지므로(볼륨은 `prevent_destroy`라 apply가 멈춘다) 처음 한 번만 고른다.
2. **CI 읽기 권한 먼저.** 이 PR은 CI 역할에 EC2·SSM 읽기 권한을 더한다. 권한이 적용되기 전에는 CI plan이 AccessDenied로 실패한다.
   ```
   terraform -chdir=infra/terraform/main apply -target=aws_iam_role_policy.ci
   terraform -chdir=infra/terraform/main apply
   ```
3. **접속 확인** (5분쯤 뒤, 부팅 스크립트가 k3s를 설치한 다음). 로컬에 Session Manager 플러그인이 필요하다.
   ```
   aws ssm start-session --target $(terraform -chdir=infra/terraform/main output -raw node_instance_id)
   sudo k3s kubectl get nodes          # Ready 1개
   findmnt /var/lib/rancher            # 데이터 볼륨이 마운트돼 있어야 한다
   sudo tail -5 /var/log/cloud-init-output.log
   ```
4. **Spot 요청 확인.** 인스턴스를 교체·삭제한 뒤에는 열린 Spot 요청이 남아 새 인스턴스를 띄우지 않는지 본다.
   ```
   aws ec2 describe-spot-instance-requests --region us-east-1 \
     --query 'SpotInstanceRequests[].[SpotInstanceRequestId,State,InstanceId]' --output table
   ```
   `active`인데 인스턴스가 이 state에 없는 요청이 있으면 `aws ec2 cancel-spot-instance-requests --spot-instance-request-ids <ID>` 후 그 인스턴스를 종료한다.

## Grafana 알림과 대시보드 (ADR-015)

지표가 Grafana에 **30분 넘게 들어온 뒤** apply한다. 지표가 없던 시간도 수집 실패로 세므로, 그 전에 적용하면 실제 문제가 없어도 알림 메일이 온다.

1. Grafana 왼쪽 메뉴 → Administration → Users and access → **Service accounts**에서 역할이 **Admin**인 계정을 만들고 토큰을 만든다. Editor로는 Terraform이 만든 폴더를 다시 읽지 못하고 403이 났다(2026-12-27). 만료는 1일로 두고, 어디에도 저장하지 않으며, apply가 끝나면 서비스 계정을 지운다.
2. 저장소 폴더에서 실행한다(Git Bash). 토큰은 셸 기록에 남지 않게 `read`로 받는다.
   ```
   cp infra/terraform/main/backend.hcl infra/terraform/grafana/backend.hcl
   cp infra/terraform/grafana/terraform.tfvars.example infra/terraform/grafana/terraform.tfvars   # 메일 채우기
   export GRAFANA_URL=https://<스택 이름>.grafana.net
   export GRAFANA_STACK_ID=<스택 번호>   # grafana.com 스택 화면의 Instance ID. 없으면 메일 수신자에서 403
   read -rsp "토큰: " GRAFANA_AUTH && export GRAFANA_AUTH
   terraform -chdir=infra/terraform/grafana init -backend-config=backend.hcl
   terraform -chdir=infra/terraform/grafana plan      # 처음에는 5 to add
   terraform -chdir=infra/terraform/grafana apply
   ```
3. Grafana → Alerting → Contact points → `bluesky-email`에서 **Test**를 눌러 메일이 오는지 확인한다.
4. 처음 `init`이 만든 `.terraform.lock.hcl`을 커밋한다.

apply가 끝나면 `demo_path`가 나온다. `GRAFANA_URL` 뒤에 붙이면 로그인 없이 볼 수 있는 대시보드 주소다. 보는 사람은 읽기만 할 수 있다. 공개를 멈추려면 `main.tf`의 `is_enabled`를 `false`로 바꿔 apply한다.

알림과 대시보드는 Grafana 화면에서 고치지 않는다. 고치면 다음 apply가 되돌린다.

## 같은 계정의 다른 프로젝트

- GitHub OIDC 공급자는 gh-archive-lakehouse가 만들었다. 여기서는 `data` 소스로 읽기만 한다. 저 프로젝트에서 공급자를 지우면 이 역할도 못 쓴다.
- state 버킷, 역할, 예산은 이름에 `bluesky-stream`이 붙어 있어 저 프로젝트와 겹치지 않는다.
