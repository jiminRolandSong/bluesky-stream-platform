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
