# 이 프로젝트의 월 비용 알림 (ADR-010, CLAUDE.md §8).
# 계정을 gh-archive-lakehouse와 공유하므로 Project 태그가 붙은 비용만 센다.
# 전제: Billing 콘솔에서 비용 할당 태그 `Project`가 활성화되어 있어야 한다 (한 번만, 사람이 확인).
#
# 알림만 보낸다. 실제 $25에서 EC2를 멈추는 Budgets 액션은 EC2를 만드는 Phase 2에서 추가한다.
resource "aws_budgets_budget" "monthly" {
  name         = "bluesky-stream-monthly"
  budget_type  = "COST"
  limit_amount = tostring(var.monthly_budget_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  cost_filter {
    name   = "TagKeyValue"
    values = ["user:Project$bluesky-stream-platform"]
  }

  # 예상 $12: 계획(약 $18~19)의 2/3 지점에서 미리 안다
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 12
    threshold_type             = "ABSOLUTE_VALUE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.budget_email]
  }

  # 실제 $20: 상한까지 $5 남음. 원인을 찾을 시간
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 20
    threshold_type             = "ABSOLUTE_VALUE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.budget_email]
  }

  # 실제 $25: 상한 도달. Phase 2부터는 같은 지점에서 EC2 중지 액션도 실행된다
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = var.monthly_budget_usd
    threshold_type             = "ABSOLUTE_VALUE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.budget_email]
  }
}
