variable "region" {
  description = "AWS 리전 (ADR-011)"
  type        = string
  default     = "us-east-1"
}

variable "k3s_version" {
  description = "설치할 k3s 버전. 운영 노드(main/variables.tf)와 같게 둔다"
  type        = string
  default     = "v1.36.8+k3s1"
}

variable "volume_gb" {
  description = "루트 EBS 크기(GB)"
  type        = number
  default     = 60
}

variable "max_hours" {
  description = "이 시간이 지나면 서버가 스스로 꺼지고 삭제된다"
  type        = number
  default     = 8
}
