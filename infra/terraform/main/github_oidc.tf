# GitHub Actions가 액세스 키 없이 AWS에 접근하는 방법 (ADR-011).
# 워크플로가 GitHub가 서명한 토큰을 내밀면 이 역할을 1시간짜리 임시 자격으로 빌린다.
# 지금은 terraform plan에 필요한 읽기 권한만 준다. apply는 사람이 노트북에서 한다 (CLAUDE.md §8).

# GitHub OIDC 공급자는 계정에 하나만 만들 수 있고, gh-archive-lakehouse가 이미 만들었다.
# 그래서 여기서는 만들지 않고 읽기만 한다. 저 프로젝트의 state가 소유자다.
data "aws_iam_openid_connect_provider" "github" {
  url = "https://token.actions.githubusercontent.com"
}

# 이 저장소의 main 브랜치 push와 PR에서만 역할을 빌릴 수 있다. 포크 PR에는 GitHub가 토큰을 주지 않는다.
data "aws_iam_policy_document" "ci_assume" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [data.aws_iam_openid_connect_provider.github.arn]
    }

    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values = [
        "repo:${var.github_repo}:ref:refs/heads/main",
        "repo:${var.github_repo}:pull_request",
      ]
    }
  }
}

resource "aws_iam_role" "ci" {
  name                 = "bluesky-stream-ci"
  assume_role_policy   = data.aws_iam_policy_document.ci_assume.json
  max_session_duration = 3600
}

locals {
  # state 버킷은 bootstrap/이 만든다. 이름만 같은 규칙으로 만든다.
  tfstate_bucket_arn = "arn:aws:s3:::bluesky-stream-tfstate-${local.account_id}"
}

# terraform plan이 state와 이 루트의 리소스를 읽는 데 필요한 것만 준다.
# 리소스를 추가하면 여기에 읽기 권한도 추가해야 CI plan이 통과한다.
data "aws_iam_policy_document" "ci" {
  statement {
    sid       = "ReadState"
    actions   = ["s3:GetObject"]
    resources = ["${local.tfstate_bucket_arn}/main/terraform.tfstate"]
  }

  statement {
    sid       = "ListStateBucket"
    actions   = ["s3:ListBucket"]
    resources = [local.tfstate_bucket_arn]
  }

  # OIDC 공급자(읽기만 하는 data source)와 이 파일의 역할
  statement {
    sid = "ReadIam"
    actions = [
      "iam:GetOpenIDConnectProvider",
      "iam:ListOpenIDConnectProviders",
      "iam:GetRole",
      "iam:GetRolePolicy",
      "iam:ListRolePolicies",
      "iam:ListAttachedRolePolicies",
    ]
    resources = ["*"]
  }

  statement {
    sid = "ReadBudgets"
    actions = [
      "budgets:ViewBudget",
      "budgets:ListTagsForResource",
    ]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "ci" {
  name   = "terraform-plan-read"
  role   = aws_iam_role.ci.id
  policy = data.aws_iam_policy_document.ci.json
}
