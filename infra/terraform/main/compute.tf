# k3s 단일 노드 = EC2 t4g.medium Spot 1대 + 분리된 데이터 EBS (ADR-010).

# Canonical이 SSM 공개 파라미터로 내는 Ubuntu 24.04 LTS arm64 최신 AMI.
# Ubuntu AMI에는 SSM 에이전트가 미리 깔려 있어 SSH 없이 접속할 수 있다.
data "aws_ssm_parameter" "ubuntu_arm64" {
  name = "/aws/service/canonical/ubuntu/server/24.04/stable/current/arm64/hvm/ebs-gp3/ami-id"
}

# ---------- 인스턴스 역할 ----------
# SSM 접속은 여기, 이미지·배포 묶음 내려받기는 deploy.tf, 백업 버킷은 backup.tf.

data "aws_iam_policy_document" "node_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "node" {
  name               = "bluesky-stream-node"
  assume_role_policy = data.aws_iam_policy_document.node_assume.json
}

# Session Manager 접속과 Run Command에 필요한 AWS 관리형 정책
resource "aws_iam_role_policy_attachment" "node_ssm" {
  role       = aws_iam_role.node.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_instance_profile" "node" {
  name = "bluesky-stream-node"
  role = aws_iam_role.node.name
}

# ---------- 데이터 볼륨 ----------
# 인스턴스와 수명을 분리한다. 인스턴스를 바꿔도(AMI 교체, 재생성) Kafka 로그와 PostgreSQL 데이터가 남는다.
# k3s 전체 데이터 디렉터리(/var/lib/rancher)를 여기에 마운트한다. 컨테이너 이미지, local-path PVC가 모두 들어간다.
resource "aws_ebs_volume" "data" {
  availability_zone = var.availability_zone
  size              = var.data_volume_gb
  type              = "gp3" # 기본 3000 IOPS·125MB/s는 추가 요금 없음
  encrypted         = true

  tags = { Name = "bluesky-stream-data" }

  # 실수로 plan에 교체·삭제가 뜨면 apply가 멈추게 한다. 정말 지울 때(Phase 7 정리)는 이 줄을 먼저 지운다.
  lifecycle {
    prevent_destroy = true
  }
}

# ---------- 인스턴스 ----------

resource "aws_instance" "node" {
  ami                    = data.aws_ssm_parameter.ubuntu_arm64.insecure_value # 공개 AMI ID라 민감값이 아니다
  instance_type          = "t4g.medium"
  subnet_id              = aws_subnet.public.id
  vpc_security_group_ids = [aws_security_group.node.id]
  iam_instance_profile   = aws_iam_instance_profile.node.name

  # 노드 이름(k3s)은 호스트 이름 ip-10-20-1-NN에서 온다. 로컬 디스크 PV(Kafka·PG)는 그 노드 이름에
  # 묶이므로, 인스턴스가 교체돼도 같은 사설 IP를 받아야 파드가 데이터 볼륨의 PV에 다시 붙는다.
  private_ip = var.node_private_ip

  # ADR-010: Spot. persistent + stop이라 회수돼도 terminate되지 않고 멈췄다가 용량이 생기면 다시 켜진다.
  # 디스크(루트·데이터)가 그대로 남아 재시작 후 커서·offset으로 이어서 수집한다.
  instance_market_options {
    market_type = "spot"
    spot_options {
      spot_instance_type             = "persistent"
      instance_interruption_behavior = "stop"
    }
  }

  # IMDSv2만 허용한다(토큰 없는 메타데이터 요청 차단).
  # hop 2: 파드 안(컨테이너 네트워크를 한 번 더 거침)에서도 메타데이터에 닿게 한다.
  # 백업 사이드카가 인스턴스 역할 자격을 받으려면 필요하다(backup.tf). 대가: 노드의 모든 파드가
  # 인스턴스 역할(ECR pull, 배포 묶음 읽기, 백업 버킷 읽기·쓰기)을 쓸 수 있다. 단일 노드에 우리 앱만 돌아 받아들인다.
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
  }

  # 루트는 OS만 담으므로 작게. k3s 데이터는 데이터 볼륨에 있다.
  # default_tags는 루트 볼륨에 자동으로 붙지 않아 Budgets가 세도록 직접 붙인다.
  root_block_device {
    volume_size = var.root_volume_gb
    volume_type = "gp3"
    encrypted   = true
    tags = {
      Name    = "bluesky-stream-root"
      Project = "bluesky-stream-platform"
    }
  }

  # 줄바꿈을 LF로 고정한다. Windows에서 체크아웃하면 파일이 CRLF가 되어, 같은 스크립트인데도
  # CI(Linux) plan과 달라 보여 인스턴스 교체가 뜬다(2026-12-20 첫 apply 뒤 실제로 발생).
  user_data = replace(templatefile("${path.module}/node-user-data.sh.tftpl", {
    data_volume_id                  = aws_ebs_volume.data.id
    k3s_version                     = var.k3s_version
    ecr_credential_provider_version = var.ecr_credential_provider_version
  }), "\r\n", "\n")
  # user_data를 고치면 인스턴스를 새로 만든다. 데이터는 별도 볼륨이라 남는다.
  user_data_replace_on_change = true

  # 새 AMI가 나올 때마다 인스턴스가 교체되지 않게 한다. 올릴 때는 -replace로 일부러 교체한다.
  lifecycle {
    ignore_changes = [ami]
  }

  tags = { Name = "bluesky-stream-node" }
}

# 부팅 스크립트가 이 볼륨이 붙을 때까지 기다렸다가 마운트한다.
resource "aws_volume_attachment" "data" {
  device_name = "/dev/sdf" # Nitro 인스턴스에서는 /dev/nvme1n1 같은 이름으로 보인다. 스크립트는 볼륨 ID로 찾는다
  volume_id   = aws_ebs_volume.data.id
  instance_id = aws_instance.node.id
}
