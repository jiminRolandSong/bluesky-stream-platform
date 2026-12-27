variable "alert_email" {
  description = "알림을 받을 메일 주소. tfvars나 TF_VAR_alert_email로 넘기고 커밋하지 않는다"
  type        = string
}

variable "prometheus_uid" {
  description = "지표가 쌓이는 데이터 소스의 UID. Grafana Cloud가 만들어 둔 기본값"
  type        = string
  default     = "grafanacloud-prom"
}
