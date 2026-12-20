output "ci_role_arn" {
  description = "GitHub Actions가 빌리는 역할"
  value       = aws_iam_role.ci.arn
}

output "node_instance_id" {
  description = "k3s 노드. 접속: aws ssm start-session --target <이 값>"
  value       = aws_instance.node.id
}

output "data_volume_id" {
  description = "k3s 데이터 볼륨 (/var/lib/rancher)"
  value       = aws_ebs_volume.data.id
}

output "deploy_role_arn" {
  description = "배포 워크플로가 빌리는 역할 (ADR-014)"
  value       = aws_iam_role.deploy.arn
}

output "ecr_repository_url" {
  description = "앱 이미지 저장소"
  value       = aws_ecr_repository.app.repository_url
}
