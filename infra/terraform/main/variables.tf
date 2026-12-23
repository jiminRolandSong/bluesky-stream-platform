variable "region" {
  description = "AWS 리전 (ADR-011)"
  type        = string
  default     = "us-east-1"
}

variable "github_repo" {
  description = "OIDC 역할을 빌릴 수 있는 저장소 (owner/name)"
  type        = string
  default     = "jiminRolandSong/bluesky-stream-platform"
}

variable "github_owner_id" {
  description = "github_repo 소유자의 숫자 ID. OIDC 토큰 sub의 새 형식에 들어간다 (gh api users/<owner> --jq .id)"
  type        = number
  default     = 124591008
}

variable "github_repo_id" {
  description = "github_repo의 숫자 ID. OIDC 토큰 sub의 새 형식에 들어간다 (gh api repos/<owner>/<name> --jq .id)"
  type        = number
  default     = 1494467141
}

variable "budget_email" {
  description = "Budgets 알림을 받을 메일 주소. tfvars나 TF_VAR_budget_email로 넘기고 커밋하지 않는다"
  type        = string
  sensitive   = true
}

variable "monthly_budget_usd" {
  description = "월 운영비 상한 (ADR-002, ADR-010)"
  type        = number
  default     = 25
}

variable "availability_zone" {
  description = "노드·서브넷·데이터 EBS의 AZ. apply 직전에 t4g.medium Spot이 가장 싼 AZ로 고른다 (ADR-010, infra/terraform/README.md)"
  type        = string
  default     = "us-east-1d"
}

variable "node_private_ip" {
  description = "노드의 고정 사설 IP. k3s 노드 이름(ip-10-20-1-33)과 로컬 PV가 이 값에 묶인다. 바꾸면 인스턴스가 교체되고 PV가 옛 노드 이름을 가리킨다"
  type        = string
  default     = "10.20.1.33"
}

variable "k3s_version" {
  description = "설치할 k3s 버전. 바꾸면 인스턴스가 새로 만들어진다(데이터 볼륨은 유지)"
  type        = string
  default     = "v1.36.8+k3s1"
}

variable "root_volume_gb" {
  description = "루트 EBS 크기(GB). OS만 담는다"
  type        = number
  default     = 10
}

variable "data_volume_gb" {
  description = "데이터 EBS 크기(GB). k3s 데이터 전체(이미지, Kafka, PostgreSQL) (ADR-010)"
  type        = number
  default     = 60
}

variable "ecr_credential_provider_version" {
  description = "kubelet ECR 자격 공급자(cloud-provider-aws) 버전. k3s의 Kubernetes 마이너 버전과 맞춘다 (ADR-014)"
  type        = string
  default     = "v1.36.2"
}
