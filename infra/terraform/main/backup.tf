# PostgreSQL 백업 버킷 (ADR-002, ADR-012). Barman Cloud 플러그인이 베이스 백업과 WAL을 여기에 쓴다.
# 보존(7일)은 플러그인의 retentionPolicy가 지운다(deploy/k3s/objectstore.yaml). 버킷 규칙으로 지우면
# 플러그인이 모르는 사이 WAL이 사라져 복구 가능한 시점이 거짓이 되므로, 여기서는 지우지 않는다.

resource "aws_s3_bucket" "backup" {
  bucket = "bluesky-stream-backup-${local.account_id}"
}

resource "aws_s3_bucket_public_access_block" "backup" {
  bucket                  = aws_s3_bucket.backup.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "backup" {
  bucket = aws_s3_bucket.backup.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "backup" {
  bucket = aws_s3_bucket.backup.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# 업로드가 중간에 끊긴 조각(멀티파트)만 정리한다. 완성된 백업은 건드리지 않는다.
resource "aws_s3_bucket_lifecycle_configuration" "backup" {
  bucket = aws_s3_bucket.backup.id
  rule {
    id     = "abort-incomplete-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

# 노드 역할에 이 버킷 읽기·쓰기를 준다. PostgreSQL 파드의 플러그인 사이드카가 인스턴스 메타데이터로 이 자격을 받는다.
# 지우기(DeleteObject)는 보존 기간이 지난 백업을 플러그인이 정리할 때 필요하다.
data "aws_iam_policy_document" "node_backup" {
  statement {
    sid       = "ListBackupBucket"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.backup.arn]
  }

  statement {
    sid       = "ReadWriteBackups"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.backup.arn}/*"]
  }
}

resource "aws_iam_role_policy" "node_backup" {
  name   = "postgres-backup"
  role   = aws_iam_role.node.id
  policy = data.aws_iam_policy_document.node_backup.json
}
