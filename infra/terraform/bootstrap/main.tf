# Terraform state 버킷 (ADR-011). infra/terraform/main/의 상태 파일과 잠금 파일이 여기에 저장된다.
# 같은 계정의 gh-archive-lakehouse state 버킷과 섞지 않으려고 프로젝트별로 따로 만든다.
# 계정 ID를 코드에 쓰지 않으려고 이름을 현재 계정에서 만든다.

data "aws_caller_identity" "current" {}

resource "aws_s3_bucket" "tfstate" {
  bucket = "bluesky-stream-tfstate-${data.aws_caller_identity.current.account_id}"

  # state를 잃으면 모든 리소스를 다시 import해야 한다. 실수로 지우지 않게 막는다.
  lifecycle {
    prevent_destroy = true
  }
}

# 버킷 정책만으로 권한을 관리한다 (ACL 끔).
resource "aws_s3_bucket_ownership_controls" "tfstate" {
  bucket = aws_s3_bucket.tfstate.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_public_access_block" "tfstate" {
  bucket = aws_s3_bucket.tfstate.id

  block_public_acls       = true
  ignore_public_acls      = true
  block_public_policy     = true
  restrict_public_buckets = true
}

# 잘못된 apply로 state가 망가지면 이전 버전으로 되돌린다.
resource "aws_s3_bucket_versioning" "tfstate" {
  bucket = aws_s3_bucket.tfstate.id

  versioning_configuration {
    status = "Enabled"
  }
}

# SSE-S3(AES256). KMS 키는 월 요금이 생기고, 이 버킷에는 SSE-S3로 충분하다.
resource "aws_s3_bucket_server_side_encryption_configuration" "tfstate" {
  bucket = aws_s3_bucket.tfstate.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# 이전 버전은 90일 뒤 지운다. 되돌리기에는 충분하고, 버전이 끝없이 쌓이지 않는다.
resource "aws_s3_bucket_lifecycle_configuration" "tfstate" {
  bucket = aws_s3_bucket.tfstate.id

  rule {
    id     = "expire-old-state-versions"
    status = "Enabled"

    filter {}

    noncurrent_version_expiration {
      noncurrent_days = 90
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  # 버전 관리가 켜진 뒤에 규칙을 건다.
  depends_on = [aws_s3_bucket_versioning.tfstate]
}

# HTTPS가 아닌 요청은 거부한다. state에는 리소스 정보가 평문으로 들어 있다.
data "aws_iam_policy_document" "tfstate" {
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]
    resources = [
      aws_s3_bucket.tfstate.arn,
      "${aws_s3_bucket.tfstate.arn}/*",
    ]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "tfstate" {
  bucket = aws_s3_bucket.tfstate.id
  policy = data.aws_iam_policy_document.tfstate.json

  # 공개 차단 설정이 먼저 적용되어야 정책 적용이 충돌하지 않는다.
  depends_on = [aws_s3_bucket_public_access_block.tfstate]
}
