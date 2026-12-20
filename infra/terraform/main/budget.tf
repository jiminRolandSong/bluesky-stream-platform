# 이 프로젝트의 월 비용 알림 (ADR-010, CLAUDE.md §8).
# 계정을 gh-archive-lakehouse와 공유하므로 Project 태그가 붙은 비용만 센다.
# 전제: Billing 콘솔에서 비용 할당 태그 `Project`가 활성화되어 있어야 한다 (한 번만, 사람이 확인).
#
# 알림 3개 + 실제 $25에서 노드를 멈추는 Budgets 액션(이 파일 아래).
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

  # 실제 $25: 상한 도달. 같은 지점에서 아래 EC2 중지 액션도 실행된다
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = var.monthly_budget_usd
    threshold_type             = "ABSOLUTE_VALUE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.budget_email]
  }
}

# ---------- 실제 $25에서 EC2 중지 (ADR-010, CLAUDE.md §8) ----------
# 알림만으로는 자는 동안 상한을 넘을 수 있다. 실제 비용이 상한에 닿으면 Budgets가 직접 노드를 멈춘다.
# 멈추는 방법은 AWS가 제공하는 SSM Automation 문서(AWS-StopEC2Instance)다.
# persistent Spot을 사람이 아닌 API로 멈춰도 "사용자가 멈춤" 상태가 되어 다시 켜지지 않는다. 다시 켤 때는 사람이 start한다.
# 멈춘 기간은 SLO 위반으로 기록한다(ADR-010).

data "aws_iam_policy_document" "budget_action_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["budgets.amazonaws.com"]
    }
    # 다른 계정의 Budgets가 이 역할을 빌리지 못하게 한다(혼동된 대리자 방지).
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role" "budget_action" {
  name               = "bluesky-stream-budget-action"
  assume_role_policy = data.aws_iam_policy_document.budget_action_assume.json
}

# AWS 관리형 정책(AWSBudgetsActions_RolePolicyForResourceAdministrationWithSSM)은 계정의 모든 EC2·RDS를
# 멈출 수 있다. 계정을 gh-archive-lakehouse와 공유하므로(CLAUDE.md §8) 이 노드 하나만 멈추도록 직접 좁힌다.
data "aws_iam_policy_document" "budget_action" {
  statement {
    sid     = "StartStopAutomation"
    actions = ["ssm:StartAutomationExecution"]
    resources = [
      "arn:aws:ssm:${var.region}::document/AWS-StopEC2Instance",
      "arn:aws:ssm:${var.region}:${local.account_id}:automation-definition/AWS-StopEC2Instance:*",
      "arn:aws:ssm:${var.region}:${local.account_id}:automation-execution/*",
    ]
  }

  # Automation이 이 역할로 실제 중지를 호출한다. SSM을 거친 호출만 허용한다.
  statement {
    sid       = "StopThisNodeViaSsm"
    actions   = ["ec2:StopInstances"]
    resources = [aws_instance.node.arn]
    condition {
      test     = "ForAnyValue:StringEquals"
      variable = "aws:CalledVia"
      values   = ["ssm.amazonaws.com"]
    }
  }

  # 중지가 끝났는지 확인한다. 이 API는 리소스를 좁힐 수 없다.
  statement {
    sid       = "WatchInstanceStatus"
    actions   = ["ec2:DescribeInstanceStatus", "ec2:DescribeInstances"]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "budget_action" {
  name   = "stop-node"
  role   = aws_iam_role.budget_action.id
  policy = data.aws_iam_policy_document.budget_action.json
}

resource "aws_budgets_budget_action" "stop_node" {
  budget_name        = aws_budgets_budget.monthly.name
  action_type        = "RUN_SSM_DOCUMENTS"
  approval_model     = "AUTOMATIC" # 사람 승인을 기다리지 않는다. 기다리면 상한이 보장이 아니게 된다
  notification_type  = "ACTUAL"
  execution_role_arn = aws_iam_role.budget_action.arn

  action_threshold {
    action_threshold_type  = "ABSOLUTE_VALUE"
    action_threshold_value = var.monthly_budget_usd
  }

  definition {
    ssm_action_definition {
      action_sub_type = "STOP_EC2_INSTANCES"
      region          = var.region
      instance_ids    = [aws_instance.node.id]
    }
  }

  subscriber {
    address           = var.budget_email
    subscription_type = "EMAIL"
  }
}
