# 앱 배포 경로 (ADR-014):
#   GitHub Actions(main) --OIDC--> 배포 역할 --> 이미지 ECR push, 배포 묶음 S3 업로드, SSM 명령
#   노드 SSM 에이전트 --인스턴스 역할--> 묶음 내려받기 --> 배포 스크립트가 k3s kubectl apply
# Terraform apply는 여전히 사람이 한다. 이 역할은 앱 매니페스트만 바꾼다.

# ---------- 배포 묶음 버킷 ----------

resource "aws_s3_bucket" "deploy" {
  bucket = "bluesky-stream-deploy-${local.account_id}"
}

resource "aws_s3_bucket_public_access_block" "deploy" {
  bucket                  = aws_s3_bucket.deploy.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "deploy" {
  bucket = aws_s3_bucket.deploy.id
  rule {
    object_ownership = "BucketOwnerEnforced" # ACL을 쓰지 않는다
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "deploy" {
  bucket = aws_s3_bucket.deploy.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# 묶음은 배포 순간에만 필요하다. 30일 뒤 지운다(되돌릴 때는 옛 커밋으로 워크플로를 다시 돌린다).
resource "aws_s3_bucket_lifecycle_configuration" "deploy" {
  bucket = aws_s3_bucket.deploy.id
  rule {
    id     = "expire-releases"
    status = "Enabled"
    filter {
      prefix = "releases/"
    }
    expiration {
      days = 30
    }
  }
}

# ---------- SSM 문서: 노드에서 도는 배포 명령 ----------
# 배포 역할은 이 문서 하나만 실행할 수 있다. 임의의 셸 명령(AWS-RunShellScript)은 실행하지 못한다.
resource "aws_ssm_document" "deploy" {
  name            = "bluesky-stream-deploy"
  document_type   = "Command"
  document_format = "YAML"
  # 줄바꿈을 LF로 고정한다(compute.tf user_data와 같은 이유).
  content = replace(templatefile("${path.module}/ssm-deploy.yaml.tftpl", {
    bucket = aws_s3_bucket.deploy.id
    region = var.region
  }), "\r\n", "\n")
}

# ---------- 배포 역할 ----------

# main 브랜치(push와 수동 실행)에서만 빌릴 수 있다. PR에서는 빌릴 수 없다.
# 새·옛 sub 형식을 둘 다 받는 이유는 github_oidc.tf와 같다.
data "aws_iam_policy_document" "deploy_assume" {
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
        "repo:${var.github_repo}:ref:refs/heads/main",
      ]
    }
  }
}

resource "aws_iam_role" "deploy" {
  name                 = "bluesky-stream-deploy"
  assume_role_policy   = data.aws_iam_policy_document.deploy_assume.json
  max_session_duration = 3600
}

data "aws_iam_policy_document" "deploy" {
  # docker login용 토큰. 이 API는 리소스를 좁힐 수 없다.
  statement {
    sid       = "EcrLogin"
    actions   = ["ecr:GetAuthorizationToken"]
    resources = ["*"]
  }

  statement {
    sid = "EcrPushApp"
    actions = [
      "ecr:BatchCheckLayerAvailability",
      "ecr:BatchGetImage",
      "ecr:InitiateLayerUpload",
      "ecr:UploadLayerPart",
      "ecr:CompleteLayerUpload",
      "ecr:PutImage",
    ]
    resources = [aws_ecr_repository.app.arn]
  }

  statement {
    sid       = "UploadBundle"
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.deploy.arn}/releases/*"]
  }

  # 이 문서를 이 인스턴스에서만 실행할 수 있다. 두 리소스가 모두 허용돼야 SendCommand가 통과한다.
  statement {
    sid       = "RunDeployDocument"
    actions   = ["ssm:SendCommand"]
    resources = [aws_ssm_document.deploy.arn, aws_instance.node.arn]
  }

  # 명령 결과(성공·실패, 출력)를 읽고, 명령을 보낼 노드의 인스턴스 ID를 찾는다. 이 API들은 리소스를 좁힐 수 없다.
  statement {
    sid       = "ReadCommandResultAndFindNode"
    actions   = ["ssm:GetCommandInvocation", "ssm:ListCommandInvocations", "ec2:DescribeInstances"]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "deploy" {
  name   = "deploy-app"
  role   = aws_iam_role.deploy.id
  policy = data.aws_iam_policy_document.deploy.json
}

# ---------- 노드가 배포에 필요한 권한 ----------

data "aws_iam_policy_document" "node_deploy" {
  # kubelet의 ecr-credential-provider가 pull 토큰을 받는다.
  statement {
    sid       = "EcrLogin"
    actions   = ["ecr:GetAuthorizationToken"]
    resources = ["*"]
  }

  statement {
    sid = "EcrPullApp"
    actions = [
      "ecr:BatchCheckLayerAvailability",
      "ecr:BatchGetImage",
      "ecr:GetDownloadUrlForLayer",
    ]
    resources = [aws_ecr_repository.app.arn]
  }

  # SSM 에이전트(aws:downloadContent)가 묶음을 내려받는다.
  statement {
    sid       = "DownloadBundle"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.deploy.arn}/releases/*"]
  }
}

resource "aws_iam_role_policy" "node_deploy" {
  name   = "pull-app-and-bundle"
  role   = aws_iam_role.node.id
  policy = data.aws_iam_policy_document.node_deploy.json
}
