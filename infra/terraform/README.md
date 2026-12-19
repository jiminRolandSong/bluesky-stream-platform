# infra/terraform

한국어 원본. 사람이 노트북에서 실행한다 (CLAUDE.md §8). 에이전트는 apply하지 않는다.

| 루트 | 무엇 | state |
|---|---|---|
| `bootstrap/` | state 버킷 `bluesky-stream-tfstate-<계정 ID>` | 로컬 (한 번만 apply) |
| `main/` | GitHub OIDC 역할 `bluesky-stream-ci`, Budgets `bluesky-stream-monthly` (Phase 2부터 EC2·k3s) | S3 + 네이티브 잠금 |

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

## 같은 계정의 다른 프로젝트

- GitHub OIDC 공급자는 gh-archive-lakehouse가 만들었다. 여기서는 `data` 소스로 읽기만 한다. 저 프로젝트에서 공급자를 지우면 이 역할도 못 쓴다.
- state 버킷, 역할, 예산은 이름에 `bluesky-stream`이 붙어 있어 저 프로젝트와 겹치지 않는다.
