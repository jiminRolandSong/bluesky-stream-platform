output "ci_role_arn" {
  description = "GitHub Actions가 빌리는 역할"
  value       = aws_iam_role.ci.arn
}
