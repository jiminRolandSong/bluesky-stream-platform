# PITR 리허설용 임시 서버 (Phase 5). 운영 노드를 잃었다고 치고, 빈 서버에서 S3 백업만으로 DB를 되살린다.
# 리허설 때만 apply하고 끝나면 destroy한다. state가 main/과 달라서 destroy해도 운영 리소스는 그대로다.
# 절차: docs/runbooks/pitr-rehearsal.md

# ---------- 운영 네트워크 빌려 쓰기 (읽기만) ----------

data "aws_subnet" "public" {
  tags = { Name = "bluesky-stream-public" }
}

# 들어오는 포트가 없는 보안 그룹이다. 접속은 SSM으로만 한다 (ADR-011).
data "aws_security_group" "node" {
  tags = { Name = "bluesky-stream-node" }
}

# ---------- 인스턴스 역할 ----------

data "aws_iam_policy_document" "assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "restore" {
  name               = "bluesky-stream-restore"
  assume_role_policy = data.aws_iam_policy_document.assume.json
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.restore.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

# 백업은 읽기만 준다. 복구한 DB가 운영 백업을 덮어쓰거나 지우는 일을 권한에서 막는다.
data "aws_iam_policy_document" "read_backup" {
  statement {
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = ["arn:aws:s3:::bluesky-stream-backup-${local.account_id}"]
  }

  statement {
    actions   = ["s3:GetObject"]
    resources = ["arn:aws:s3:::bluesky-stream-backup-${local.account_id}/*"]
  }
}

resource "aws_iam_role_policy" "read_backup" {
  name   = "read-postgres-backup"
  role   = aws_iam_role.restore.id
  policy = data.aws_iam_policy_document.read_backup.json
}

resource "aws_iam_instance_profile" "restore" {
  name = "bluesky-stream-restore"
  role = aws_iam_role.restore.name
}

# ---------- 인스턴스 ----------

data "aws_ssm_parameter" "ubuntu_arm64" {
  name = "/aws/service/canonical/ubuntu/server/24.04/stable/current/arm64/hvm/ebs-gp3/ami-id"
}

resource "aws_instance" "restore" {
  ami                    = data.aws_ssm_parameter.ubuntu_arm64.insecure_value # 공개 AMI ID라 민감값이 아니다
  instance_type          = "t4g.medium"                                       # 운영 노드와 같아야 복구 시간이 의미가 있다
  subnet_id              = data.aws_subnet.public.id
  vpc_security_group_ids = [data.aws_security_group.node.id]
  iam_instance_profile   = aws_iam_instance_profile.restore.name

  # Spot을 쓰지 않는다. 몇 시간에 몇 센트 차이인데, 도중에 회수되면 복구 시간을 잴 수 없다.
  # destroy를 잊어도 max_hours 뒤 서버가 스스로 꺼지고(아래 user_data), 꺼지면 삭제된다.
  instance_initiated_shutdown_behavior = "terminate"

  # hop 2: 플러그인 사이드카(파드)가 인스턴스 역할로 S3를 읽는다. 운영 노드와 같다 (main/compute.tf).
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
  }

  # OS, 이미지, DB(약 22GB), 받아 온 WAL이 모두 들어간다. 인스턴스와 함께 지워진다.
  root_block_device {
    volume_size = var.volume_gb
    volume_type = "gp3"
    encrypted   = true
    tags = {
      Name    = "bluesky-stream-restore"
      Project = "bluesky-stream-platform"
    }
  }

  # 복구 스크립트가 권한을 다 가진 뒤에 돌도록, 정책이 붙은 다음 서버를 만든다.
  depends_on = [aws_iam_role_policy.read_backup, aws_iam_role_policy_attachment.ssm]

  # 줄바꿈을 LF로 고정한다. 이유는 main/compute.tf의 user_data와 같다.
  user_data = replace(<<-EOF
    #!/bin/bash
    set -euo pipefail
    shutdown -h +${var.max_hours * 60}
    mkdir -p /etc/rancher/k3s
    printf 'write-kubeconfig-mode: "0600"\ndisable: [traefik, servicelb]\n' > /etc/rancher/k3s/config.yaml
    curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION="${var.k3s_version}" sh -s - server
  EOF
  , "\r\n", "\n")
  user_data_replace_on_change = true

  tags = { Name = "bluesky-stream-restore" }
}
