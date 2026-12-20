# GitHub Actions가 액세스 키 없이 AWS에 접근하는 방법 (ADR-011).
# 워크플로가 GitHub가 서명한 토큰을 내밀면 이 역할을 1시간짜리 임시 자격으로 빌린다.
# 지금은 terraform plan에 필요한 읽기 권한만 준다. apply는 사람이 노트북에서 한다 (CLAUDE.md §8).

# GitHub OIDC 공급자는 계정에 하나만 만들 수 있고, gh-archive-lakehouse가 이미 만들었다.
# 그래서 여기서는 만들지 않고 읽기만 한다. 저 프로젝트의 state가 소유자다.
data "aws_iam_openid_connect_provider" "github" {
  url = "https://token.actions.githubusercontent.com"
}

# GitHub는 2026-04부터 새로 만든 저장소의 토큰 sub에 소유자·저장소 ID를 붙인다
# (예: repo:owner@123/name@456:pull_request). 이름이 바뀌어도 같은 저장소임을 보장하려는 것이다.
# 이 저장소는 그 뒤에 만들어져 새 형식을 받는다. 2026-12-19 CloudTrail의 AccessDenied 기록으로 확인했다.
locals {
  github_repo_owner     = split("/", var.github_repo)[0]
  github_repo_name      = split("/", var.github_repo)[1]
  github_repo_immutable = "${local.github_repo_owner}@${var.github_owner_id}/${local.github_repo_name}@${var.github_repo_id}"
}

# 이 저장소의 main 브랜치 push와 PR에서만 역할을 빌릴 수 있다. 포크 PR에는 GitHub가 토큰을 주지 않는다.
# 새 형식(ID 포함)과 이전 형식(이름만)을 둘 다 받는다. GitHub가 저장소 설정으로 형식을 바꿀 수 있어서다.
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
        "repo:${local.github_repo_immutable}:ref:refs/heads/main",
        "repo:${local.github_repo_immutable}:pull_request",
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

  # network.tf, compute.tf. Describe*는 리소스 단위로 좁힐 수 없어 "*"다.
  statement {
    sid = "ReadEc2"
    actions = [
      "ec2:DescribeVpcs",
      "ec2:DescribeVpcAttribute",
      "ec2:DescribeSubnets",
      "ec2:DescribeInternetGateways",
      "ec2:DescribeRouteTables",
      "ec2:DescribeSecurityGroups",
      "ec2:DescribeSecurityGroupRules",
      "ec2:DescribeInstances",
      "ec2:DescribeInstanceAttribute",
      "ec2:DescribeInstanceTypes",
      "ec2:DescribeInstanceCreditSpecifications",
      "ec2:DescribeVolumes",
      "ec2:DescribeTags",
      "ec2:DescribeNetworkInterfaces",
      "ec2:DescribeSpotInstanceRequests",
    ]
    resources = ["*"]
  }

  # AMI ID를 담은 공개 파라미터와 인스턴스 프로필
  statement {
    sid       = "ReadAmiParameter"
    actions   = ["ssm:GetParameter"]
    resources = ["arn:aws:ssm:${var.region}::parameter/aws/service/canonical/*"]
  }

  statement {
    sid       = "ReadInstanceProfile"
    actions   = ["iam:GetInstanceProfile"]
    resources = ["*"]
  }

  # ecr.tf, deploy.tf, backup.tf
  statement {
    sid = "ReadEcr"
    actions = [
      "ecr:DescribeRepositories",
      "ecr:GetLifecyclePolicy",
      "ecr:ListTagsForResource",
    ]
    resources = ["*"]
  }

  statement {
    sid = "ReadProjectBuckets"
    actions = [
      "s3:GetBucket*",
      "s3:GetAccelerateConfiguration",
      "s3:GetEncryptionConfiguration",
      "s3:GetLifecycleConfiguration",
      "s3:GetReplicationConfiguration",
      "s3:ListBucket",
    ]
    resources = [
      "arn:aws:s3:::bluesky-stream-deploy-${local.account_id}",
      "arn:aws:s3:::bluesky-stream-backup-${local.account_id}",
    ]
  }

  statement {
    sid = "ReadSsmDocument"
    actions = [
      "ssm:DescribeDocument",
      "ssm:DescribeDocumentPermission",
      "ssm:GetDocument",
      "ssm:ListTagsForResource",
    ]
    resources = ["*"]
  }

  statement {
    sid = "ReadBudgets"
    actions = [
      "budgets:ViewBudget",
      "budgets:ListTagsForResource",
      "budgets:DescribeBudgetAction",
      "budgets:DescribeBudgetActionsForBudget",
    ]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "ci" {
  name   = "terraform-plan-read"
  role   = aws_iam_role.ci.id
  policy = data.aws_iam_policy_document.ci.json
}
